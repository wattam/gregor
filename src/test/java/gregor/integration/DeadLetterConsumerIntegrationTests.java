package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.DeliveryOutcome;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointHealthRepository;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.DefaultKafkaManualSyncCommit;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.model.Model;
import org.apache.camel.spi.RouteController;
import org.apache.camel.spi.Synchronization;
import org.apache.commons.lang3.Strings;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.context.ConfigurableApplicationContext;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

class DeadLetterConsumerIntegrationTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = new EndpointHealthKey(CassandraTestRows.TENANT_ID, CassandraTestRows.ENDPOINT_ID);
    private static final String HEALTH_FAILURE_MESSAGE = "Endpoint health persistence not confirmed";
    private static final String BREAKER_FAILURE_MESSAGE = "Endpoint circuit breaker persistence not confirmed";
    private static final String PAYLOAD_MARKER = "private-payload-marker";
    private static final String SCHEMA_MARKER = "private-raw-schema-marker";
    private static final String SIGNING_MARKER = "whsec_private_header_marker";
    private static final Instant EXPIRED_TIMESTAMP = Instant.EPOCH;

    @ParameterizedTest
    @CsvSource({"ATTEMPT, false, RESUME", "ATTEMPT, true, RESUME", "ATTEMPT, false, RECONNECT", "OCCURRENCE, false, RESUME", "OCCURRENCE, true, RESUME", "OCCURRENCE, false, RECONNECT"})
    void recoversThePendingRowBeforeAReadableBeyondEndCommit(StreamKind streamKind, boolean appliesBeforeFailure, SameProcessRecovery sameProcessRecovery) throws Exception {
        try (
                Input input = new Input(streamKind, TimestampType.CREATE_TIME);
                WriteFault writeFault = new WriteFault(streamKind, appliesBeforeFailure);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), writeFault::decorateSession)
        ) {
            PendingRecovery pendingRecovery = suspendWithPendingRecord(input, writeFault, applicationContext);
            switch (sameProcessRecovery) {
                case RESUME -> input.camelConsumer(applicationContext).resume();
                case RECONNECT -> input.reconnect(applicationContext);
            }
            assertSuccess(input.next(), pendingRecovery.first());
            assertSuccess(input.next(), pendingRecovery.follower());
            assertSuccess(input.next(), pendingRecovery.seeded());
            input.awaitCommit(pendingRecovery.seeded());
            assertMissing(applicationContext, streamKind, pendingRecovery.trimmedId());
            WriteSnapshot recoveredWrite = captureWrite(applicationContext, streamKind, pendingRecovery.firstId(), pendingRecovery.first());
            if (appliesBeforeFailure) {
                recoveredWrite.assertUnchangedFrom(pendingRecovery.unacknowledgedWrite());
            }
            Assertions.assertThat(snapshot(applicationContext, streamKind, pendingRecovery.followerId())).isNotNull();
            Assertions.assertThat(snapshot(applicationContext, streamKind, pendingRecovery.seededId())).isNotNull();
        }
    }

    @ParameterizedTest
    @EnumSource(StreamKind.class)
    void restartsAtTheReadableBrokerCommitRatherThanTheOldPendingRecord(StreamKind streamKind) throws Exception {
        try (Input input = new Input(streamKind, TimestampType.CREATE_TIME)) {
            PendingRecovery pendingRecovery;
            try (
                    WriteFault writeFault = new WriteFault(streamKind, false);
                    ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), writeFault::decorateSession)
            ) {
                pendingRecovery = suspendWithPendingRecord(input, writeFault, applicationContext);
            }
            Assertions.assertThat(input.committed(partition(pendingRecovery.seeded()))).isEqualTo(pendingRecovery.seeded().offset());

            try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
                input.start(applicationContext);
                assertSuccess(input.next(), pendingRecovery.seeded());
                input.awaitCommit(pendingRecovery.seeded());
                captureWrite(applicationContext, streamKind, pendingRecovery.seededId(), pendingRecovery.seeded());
                assertMissing(applicationContext, streamKind, pendingRecovery.trimmedId(), pendingRecovery.firstId(), pendingRecovery.followerId());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(StreamKind.class)
    void restartsAfterPersistenceBeforeOffsetAcknowledgement(StreamKind streamKind) throws Exception {
        try (Input input = new Input(streamKind, TimestampType.CREATE_TIME)) {
            UUID anchorId = UUID.randomUUID();
            UUID pendingId = UUID.randomUUID();
            UUID followerId = UUID.randomUUID();
            RecordMetadata anchor = input.send(anchorId, 0);
            RecordMetadata pending = input.send(pendingId, 0);
            RecordMetadata follower = input.send(followerId, 0);
            CountDownLatch commitReached = new CountDownLatch(1);
            CountDownLatch releaseCommit = new CountDownLatch(1);
            AtomicReference<Object> originalCommitHeader = new AtomicReference<>();
            WriteSnapshot firstWrite;
            try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
                input.start(
                        applicationContext,
                        exchange -> {
                            if (Objects.equals(exchange.getMessage().getHeader(KafkaConstants.OFFSET), pending.offset())) {
                                originalCommitHeader.set(exchange.getMessage().getHeader(KafkaConstants.MANUAL_COMMIT));
                                exchange.getMessage().setHeader(
                                        KafkaConstants.MANUAL_COMMIT,
                                        (KafkaManualCommit) () -> {
                                            commitReached.countDown();
                                            awaitGate(releaseCommit, "release offset commit gate");
                                            throw new IllegalStateException(PAYLOAD_MARKER + SCHEMA_MARKER + SIGNING_MARKER);
                                        }
                                );
                            }
                        }
                );
                try {
                    assertSuccess(input.next(), anchor);
                    awaitGate(commitReached, "persistence reached offset commit");
                    Assertions.assertThat(originalCommitHeader.get()).isExactlyInstanceOf(DefaultKafkaManualSyncCommit.class);
                    firstWrite = captureWrite(applicationContext, streamKind, pendingId, pending);
                    Assertions.assertThat(input.committed(partition(pending))).isEqualTo(pending.offset());
                    assertMissing(applicationContext, streamKind, followerId);
                    org.apache.camel.component.kafka.KafkaConsumer consumer = input.camelConsumer(applicationContext);
                    consumer.suspend();
                    releaseCommit.countDown();
                    assertFailure(input.next(), pending, "Kafka persistence offset commit failed");
                    awaitPaused(consumer);
                    Assertions.assertThat(input.committed(partition(pending))).isEqualTo(pending.offset());
                    assertMissing(applicationContext, streamKind, followerId);
                } finally {
                    releaseCommit.countDown();
                }
            }

            try (ConfigurableApplicationContext restartedApplicationContext = LiveTestApplication.start("60d")) {
                input.start(restartedApplicationContext);
                assertSuccess(input.next(), pending);
                assertSuccess(input.next(), follower);
                input.awaitCommit(follower);
                captureWrite(restartedApplicationContext, streamKind, pendingId, pending).assertUnchangedFrom(firstWrite);
                Assertions.assertThat(snapshot(restartedApplicationContext, streamKind, followerId)).isNotNull();

                RecordMetadata duplicate = input.sendDuplicate(pendingId, pending);
                assertSuccess(input.next(), duplicate);
                input.awaitCommit(duplicate);
                captureWrite(restartedApplicationContext, streamKind, pendingId, pending).assertUnchangedFrom(firstWrite);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"ATTEMPT, false", "ATTEMPT, true", "OCCURRENCE, false", "OCCURRENCE, true"})
    void startsFromRetainedEarliestOrAnInRangeCommit(StreamKind streamKind, boolean commitBeyondEnd) throws Exception {
        try (Input input = new Input(streamKind, TimestampType.CREATE_TIME); ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            List<ExpectedRecord> expectedRecords = new ArrayList<>();
            for (int partition = 0; partition < 3; partition++) {
                UUID skippedId = UUID.randomUUID();
                UUID retainedId = UUID.randomUUID();
                input.send(skippedId, partition);
                RecordMetadata retained = input.send(retainedId, partition);
                TopicPartition topicPartition = partition(retained);
                if (partition < 2) {
                    input.trimBefore(retained);
                }
                if (partition == 1) {
                    input.seed(topicPartition, commitBeyondEnd ? retained.offset() + 2 : retained.offset() - 1);
                } else if (partition == 2) {
                    input.seed(topicPartition, retained.offset());
                }

                expectedRecords.add(new ExpectedRecord(retained, retainedId, skippedId));
            }

            input.start(applicationContext);
            List<Observation> observations = List.of(input.next(), input.next(), input.next());
            Assertions.assertThat(observations).containsExactlyInAnyOrderElementsOf(expectedRecords.stream().map(record -> Observation.success(record.recordMetadata())).toList());
            for (ExpectedRecord expectedRecord : expectedRecords) {
                input.awaitCommit(expectedRecord.recordMetadata());
                Assertions.assertThat(snapshot(applicationContext, streamKind, expectedRecord.retainedId())).isNotNull();
                assertMissing(applicationContext, streamKind, expectedRecord.skippedId());
            }
        }
    }

    @Test
    void storesBrokerAppendTimeInsteadOfProducerTime() throws Exception {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.now());
        Clock clock = Mockito.mock(Clock.class);
        Mockito.when(clock.instant()).thenAnswer(_ -> now.get());
        try (
                Input input = new Input(StreamKind.OCCURRENCE, TimestampType.LOG_APPEND_TIME);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", clock, bean -> bean)
        ) {
            UUID eventId = UUID.randomUUID();
            RecordMetadata recordMetadata = input.send(eventId, 0, EXPIRED_TIMESTAMP, input.value(eventId), new RecordHeaders());
            TopicPartition topicPartition = partition(recordMetadata);
            try (KafkaConsumer<String, byte[]> kafkaConsumer = KafkaTestRecords.rawConsumer(Map.of(topicPartition, recordMetadata.offset()))) {
                ConsumerRecord<String, byte[]> consumerRecord = KafkaTestRecords.awaitRawRecord(kafkaConsumer, topicPartition, recordMetadata.offset());
                Assertions.assertThat(consumerRecord.timestampType()).isEqualTo(TimestampType.LOG_APPEND_TIME);
                Instant brokerTimestamp = Instant.ofEpochMilli(consumerRecord.timestamp());
                Instant deadline = brokerTimestamp.plus(Duration.ofDays(30));
                input.start(applicationContext);
                input.awaitCommit(recordMetadata);

                DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
                DeadLetterOccurrence occurrence = repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0).orElseThrow();
                Assertions.assertThat(occurrence.deadLetteredAt()).isEqualTo(brokerTimestamp).isAfter(EXPIRED_TIMESTAMP);
                Assertions.assertThat(occurrence.expiresAt()).isEqualTo(deadline);
                UUID occurrenceId = occurrence.occurrenceId();
                now.set(deadline.minusNanos(1));
                Assertions.assertThat(repository.findById(occurrenceId)).contains(occurrence);
                for (Instant expiredTime : List.of(deadline, deadline.plusNanos(1))) {
                    now.set(expiredTime);
                    Assertions.assertThat(repository.findById(occurrenceId)).isEmpty();
                }
                CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
                Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).hasSize(1);
                Assertions.assertThat(cassandraTestRows.locatorRows(occurrenceId)).hasSize(1);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1})
    void commitsValidDeadLettersAtOrAfterTheirDeadlineWithoutWriting(long millisPastDeadline) throws Exception {
        Instant now = Instant.parse("2026-02-15T12:00:00.123Z");
        Clock clock = Clock.fixed(now, ZoneOffset.UTC);
        Instant recordTime = now.minus(Duration.ofDays(30)).minusMillis(millisPastDeadline);
        try (
                Input input = new Input(StreamKind.OCCURRENCE, TimestampType.CREATE_TIME);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", clock, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)
        ) {
            UUID eventId = UUID.randomUUID();
            RecordMetadata recordMetadata = input.send(eventId, 0, recordTime, input.value(eventId), new RecordHeaders());
            input.start(applicationContext);
            assertSuccess(input.next(), recordMetadata);
            input.awaitCommit(recordMetadata);

            CqlSession observedSession = applicationContext.getBean(CqlSession.class);
            Mockito.verify(observedSession, Mockito.never()).execute(Mockito.<Statement<?>>argThat(DeadLetterConsumerIntegrationTests::isCassandraWrite));
            Mockito.verify(observedSession, Mockito.never()).executeAsync(Mockito.<Statement<?>>argThat(DeadLetterConsumerIntegrationTests::isCassandraWrite));
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).isEmpty();
            Assertions.assertThat(cassandraTestRows.locatorRowsForEvent(eventId)).isEmpty();
        }
    }

    @Test
    void commitsAFreshDuplicateWithoutReplacingAnExactlyExpiredOccurrence() throws Exception {
        Instant recordTime = Instant.parse("2026-01-01T12:00:00.123Z");
        Instant deadline = Instant.parse("2026-01-31T12:00:00.123Z");
        AtomicReference<Instant> now = new AtomicReference<>(recordTime);
        Clock clock = Mockito.mock(Clock.class);
        Mockito.when(clock.instant()).thenAnswer(_ -> now.get());
        try (Input input = new Input(StreamKind.OCCURRENCE, TimestampType.CREATE_TIME); ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", clock, bean -> bean)) {
            UUID eventId = UUID.randomUUID();
            RecordMetadata first = input.send(eventId, 0, recordTime, input.value(eventId), new RecordHeaders());
            input.start(applicationContext);
            assertSuccess(input.next(), first);
            input.awaitCommit(first);

            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Row canonical = cassandraTestRows.canonicalRows(eventId).getFirst();
            UUID occurrenceId = canonical.getUuid("occurrence_id");
            WrittenCell canonicalCell = WrittenCell.expiring(canonical);
            WrittenCell locatorCell = WrittenCell.expiring(cassandraTestRows.locatorRows(occurrenceId).getFirst());
            now.set(deadline);
            RecordMetadata duplicate = input.send(eventId, 0, deadline, input.value(eventId), new RecordHeaders());
            assertSuccess(input.next(), duplicate);
            input.awaitCommit(duplicate);

            Assertions.assertThat(input.committed(partition(duplicate))).isEqualTo(duplicate.offset() + 1);
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            Assertions.assertThat(repository.findById(occurrenceId)).isEmpty();
            Assertions.assertThat(repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0)).isEmpty();
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("occurrence_id")).isEqualTo(occurrenceId);
                Assertions.assertThat(row.getInstant("dead_lettered_at")).isEqualTo(recordTime);
                WrittenCell.expiring(row).assertUnchangedFrom(canonicalCell);
            });
            Assertions.assertThat(cassandraTestRows.locatorRowsForEvent(eventId)).hasSize(1);
            Assertions.assertThat(cassandraTestRows.locatorRows(occurrenceId)).singleElement().satisfies(row -> WrittenCell.expiring(row).assertUnchangedFrom(locatorCell));
        }
    }

    private static boolean isCassandraWrite(Statement<?> statement) {
        if (statement instanceof BatchStatement) {
            return true;
        }
        return Strings.CI.startsWithAny(CassandraTestRows.cql(statement), "INSERT", "UPDATE", "DELETE", "BEGIN");
    }

    @Test
    void persistsMaximumClassBeforeCommittingAndStopsAtInvalidDetails() throws Exception {
        try (Input input = new Input(StreamKind.ATTEMPT, TimestampType.CREATE_TIME); ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            UUID eventId = UUID.randomUUID();
            UUID rejectedEventId = UUID.randomUUID();
            String exceptionClass = "X".repeat(128);
            DeliveryFailureDetails validDeliveryFailureDetails = new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, exceptionClass);
            DeliveryFailureDetails invalidDeliveryFailureDetails = new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, "IOException");
            RecordMetadata accepted = input.sendAttempt(0, DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId.toString(), 1, validDeliveryFailureDetails));
            RecordMetadata rejected = input.sendAttempt(0, DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), rejectedEventId.toString(), 1, invalidDeliveryFailureDetails));
            input.start(applicationContext);

            assertSuccess(input.next(), accepted);
            input.awaitCommit(accepted);
            Assertions.assertThat(LiveTestApplication.rows(applicationContext).attempts(eventId.toString(), "details"))
                    .containsExactly(Map.of("details", Map.of("type", "CONNECTION_FAILURE", "exceptionClass", exceptionClass, "message", "Webhook connection failed.")));
            assertFailure(input.next(), rejected, "Delivery attempt details are invalid");
            assertFailure(input.next(), rejected, "Delivery attempt details are invalid");
            Assertions.assertThat(input.committed(partition(rejected))).isEqualTo(rejected.offset());
            assertMissing(applicationContext, StreamKind.ATTEMPT, rejectedEventId);
        }
    }

    @Test
    void invalidRetainedAttemptBlocksItsPartitionWithoutCommitting() throws Exception {
        try (Input input = new Input(StreamKind.ATTEMPT, TimestampType.CREATE_TIME); ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            UUID eventId = UUID.randomUUID();
            UUID followerId = UUID.randomUUID();
            DeliveryAttempt invalidAttempt = DeliveryAttemptFixtures.attempt(PAYLOAD_MARKER, eventId.toString(), 1, null);
            RecordMetadata rejected = input.sendAttempt(0, invalidAttempt);
            input.send(followerId, 0);
            input.start(applicationContext);

            assertFailure(input.next(), rejected, "Delivery attempt IDs must be UUIDs");
            assertFailure(input.next(), rejected, "Delivery attempt IDs must be UUIDs");
            Assertions.assertThat(input.committed(partition(rejected))).isEqualTo(-1L);
            assertMissing(applicationContext, StreamKind.ATTEMPT, eventId, followerId);
        }
    }

    @Test
    void holdsTheOffsetAndLaterRecordsUntilTheHealthUpdateIsConfirmed() throws Exception {
        AtomicBoolean failHealthWrites = new AtomicBoolean(true);
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                Input input = new Input(StreamKind.ATTEMPT, TimestampType.CREATE_TIME);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), bean -> failHealthWrites(bean, failHealthWrites), replayTestStore.option())
        ) {
            UUID pendingId = UUID.randomUUID();
            UUID followerId = UUID.randomUUID();
            RecordMetadata pending = input.send(pendingId, 0);
            RecordMetadata follower = input.send(followerId, 0);
            input.start(applicationContext);

            assertFailure(input.next(), pending, HEALTH_FAILURE_MESSAGE);
            assertFailure(input.next(), pending, HEALTH_FAILURE_MESSAGE);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(input.committed(partition(pending))).isEqualTo(-1L);
            Assertions.assertThat(cassandraTestRows.attemptCount(pendingId.toString())).isEqualTo(1);
            Assertions.assertThat(cassandraTestRows.healthRows(ENDPOINT_HEALTH_KEY)).isEmpty();
            assertMissing(applicationContext, StreamKind.ATTEMPT, followerId);

            failHealthWrites.set(false);
            Instant deadline = Instant.now().plusSeconds(20);
            Observation observation = input.next();
            while (Objects.nonNull(observation.failure()) && Instant.now().isBefore(deadline)) {
                assertFailure(observation, pending, HEALTH_FAILURE_MESSAGE);
                observation = input.next();
            }
            Assertions.assertThat(observation.failure()).as("health update confirmed before the recovery deadline").isNull();
            assertSuccess(observation, pending);
            assertSuccess(input.next(), follower);
            input.awaitCommit(follower);
            EndpointHealth endpointHealth = applicationContext.getBean(EndpointHealthRepository.class).findByKey(ENDPOINT_HEALTH_KEY).orElseThrow();
            Assertions.assertThat(endpointHealth.revision()).isEqualTo(2L);
            Assertions.assertThat(endpointHealth.signals()).extracting(EndpointHealthSignal::eventId).containsExactlyInAnyOrder(pendingId, followerId);
        }
    }

    private static Object failHealthWrites(Object bean, AtomicBoolean failHealthWrites) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession faultingSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(invocation -> {
            if (failHealthWrites.get()) {
                throw new DriverTimeoutException("private Cassandra detail " + PAYLOAD_MARKER);
            }
            return invocation.callRealMethod();
        }).when(faultingSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isHealthWrite(statement)), Mockito.any());
        return faultingSession;
    }

    @Test
    void continuesHealthAfterRestartAndRebuildsAnUnreadableRecordThatBlocksItsPartition() throws Exception {
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); Input input = new Input(StreamKind.ATTEMPT, TimestampType.CREATE_TIME)) {
            List<UUID> eventIds = List.of(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());
            Instant attemptedAt = Instant.parse("2026-01-01T12:00:00.123Z");
            RecordMetadata first = input.sendAttempt(0, healthAttempt(eventIds.get(0), attemptedAt, DeliveryOutcome.RETRYABLE_FAILURE));
            RecordMetadata second = input.sendAttempt(0, healthAttempt(eventIds.get(1), attemptedAt.plusSeconds(60), DeliveryOutcome.SUCCEEDED));
            try (ConfigurableApplicationContext applicationContext = startWithStore(replayTestStore)) {
                input.start(applicationContext);
                assertSuccess(input.next(), first);
                assertSuccess(input.next(), second);
                input.awaitCommit(second);
            }

            RecordMetadata third = input.sendAttempt(0, healthAttempt(eventIds.get(2), attemptedAt.plusSeconds(120), DeliveryOutcome.PERMANENT_FAILURE));
            RecordMetadata blocked;
            List<List<Map<String, Object>>> auditRows;
            try (ConfigurableApplicationContext applicationContext = startWithStore(replayTestStore)) {
                input.start(applicationContext);
                assertSuccess(input.next(), third);
                input.awaitCommit(third);
                assertProjectedHealth(applicationContext, eventIds);
                CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
                auditRows = eventIds.stream().map(eventId -> cassandraTestRows.attempts(eventId.toString(), "*")).toList();

                cassandraTestRows.mutateHealth(ENDPOINT_HEALTH_KEY, "state = 'UNKNOWN'");
                Map<String, Object> unreadableRow = cassandraTestRows.healthRow(ENDPOINT_HEALTH_KEY);
                blocked = input.sendAttempt(0, healthAttempt(eventIds.get(2), attemptedAt.plusSeconds(180), DeliveryOutcome.SUCCEEDED));
                assertFailure(input.next(), blocked, HEALTH_FAILURE_MESSAGE);
                assertFailure(input.next(), blocked, HEALTH_FAILURE_MESSAGE);
                Assertions.assertThat(input.committed(partition(blocked))).isEqualTo(blocked.offset());
                Assertions.assertThat(cassandraTestRows.healthRow(ENDPOINT_HEALTH_KEY)).isEqualTo(unreadableRow);
            }

            input.awaitEmptyGroup();
            input.observations.clear();
            replayTestStore.truncate("endpoint_health");
            replayTestStore.truncate("endpoint_circuit_breaker");
            input.seed(partition(first), first.offset());
            try (ConfigurableApplicationContext applicationContext = startWithStore(replayTestStore)) {
                Assertions.assertThat(LiveTestApplication.rows(applicationContext).healthRows(ENDPOINT_HEALTH_KEY)).isEmpty();
                input.start(applicationContext);
                for (RecordMetadata recordMetadata : List.of(first, second, third, blocked)) {
                    assertSuccess(input.next(), recordMetadata);
                }
                input.awaitCommit(blocked);
                assertProjectedHealth(applicationContext, eventIds);
                CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
                Assertions.assertThat(eventIds.stream().map(eventId -> cassandraTestRows.attempts(eventId.toString(), "*")).toList()).isEqualTo(auditRows);
            }
        }
    }

    @Test
    void holdsTheOffsetAndLaterRecordsForAnInvalidBreakerRowUntilHealthAndBreakersAreRebuilt() throws Exception {
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); Input input = new Input(StreamKind.ATTEMPT, TimestampType.CREATE_TIME)) {
            Instant attemptedAt = Instant.parse("2026-01-01T12:00:00Z");
            List<RecordMetadata> failures = new ArrayList<>();
            for (int minute = 0; minute < 5; minute++) {
                failures.add(input.sendAttempt(0, healthAttempt(UUID.randomUUID(), attemptedAt.plus(Duration.ofMinutes(minute)), DeliveryOutcome.RETRYABLE_FAILURE)));
            }
            UUID blockedId = UUID.randomUUID();
            UUID followerId = UUID.randomUUID();
            RecordMetadata blocked;
            RecordMetadata follower;
            try (ConfigurableApplicationContext applicationContext = startWithStore(replayTestStore)) {
                input.start(applicationContext);
                for (RecordMetadata failure : failures) {
                    assertSuccess(input.next(), failure);
                }
                input.awaitCommit(failures.getLast());
                CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
                cassandraTestRows.mutateCircuitBreaker(ENDPOINT_HEALTH_KEY, "state = 'UNKNOWN'");
                Map<String, Object> invalidRow = cassandraTestRows.circuitBreakerRow(ENDPOINT_HEALTH_KEY);

                blocked = input.sendAttempt(0, healthAttempt(blockedId, attemptedAt.plus(Duration.ofMinutes(5)), DeliveryOutcome.SUCCEEDED));
                follower = input.sendAttempt(0, healthAttempt(followerId, attemptedAt.plus(Duration.ofMinutes(6)), DeliveryOutcome.SUCCEEDED));
                assertFailure(input.next(), blocked, BREAKER_FAILURE_MESSAGE);
                assertFailure(input.next(), blocked, BREAKER_FAILURE_MESSAGE);
                Assertions.assertThat(input.committed(partition(blocked))).isEqualTo(blocked.offset());
                Assertions.assertThat(cassandraTestRows.circuitBreakerRow(ENDPOINT_HEALTH_KEY)).isEqualTo(invalidRow);
                Assertions.assertThat(cassandraTestRows.attemptCount(blockedId.toString())).isEqualTo(1);
                assertMissing(applicationContext, StreamKind.ATTEMPT, followerId);
            }

            input.awaitEmptyGroup();
            input.observations.clear();
            replayTestStore.truncate("endpoint_health");
            replayTestStore.truncate("endpoint_circuit_breaker");
            input.seed(partition(blocked), failures.getFirst().offset());
            try (ConfigurableApplicationContext applicationContext = startWithStore(replayTestStore)) {
                input.start(applicationContext);
                for (RecordMetadata recordMetadata : failures) {
                    assertSuccess(input.next(), recordMetadata);
                }
                assertSuccess(input.next(), blocked);
                assertSuccess(input.next(), follower);
                input.awaitCommit(follower);
                Assertions.assertThat(applicationContext.getBean(EndpointCircuitBreakerRepository.class).findByKey(ENDPOINT_HEALTH_KEY))
                        .contains(EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 2L, Instant.parse("2026-01-01T12:05:00Z")));
            }
        }
    }

    private static ConfigurableApplicationContext startWithStore(ReplayTestStore replayTestStore) {
        return LiveTestApplication.start("30d", Clock.systemUTC(), bean -> bean, replayTestStore.option());
    }

    private static DeliveryAttempt healthAttempt(UUID eventId, Instant attemptedAt, DeliveryOutcome deliveryOutcome) {
        return DeliveryAttempt.newBuilder(DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId.toString(), 1, null)).setAttemptedAt(attemptedAt).setOutcome(deliveryOutcome).build();
    }

    private static void assertProjectedHealth(ConfigurableApplicationContext applicationContext, List<UUID> eventIds) {
        EndpointHealth endpointHealth = applicationContext.getBean(EndpointHealthRepository.class).findByKey(ENDPOINT_HEALTH_KEY).orElseThrow();
        Assertions.assertThat(endpointHealth.revision()).isEqualTo(3L);
        Assertions.assertThat(endpointHealth.state()).isEqualTo(EndpointHealthState.DEGRADED);
        Assertions.assertThat(endpointHealth.consecutiveFailures()).isEqualTo(1);
        Assertions.assertThat(endpointHealth.consecutiveSuccesses()).isZero();
        Assertions.assertThat(endpointHealth.signals()).containsExactly(
                new EndpointHealthSignal(eventIds.get(0), 1, 1, Instant.parse("2026-01-01T12:00:00.123Z"), gregor.dto.DeliveryOutcome.RETRYABLE_FAILURE, null, null),
                new EndpointHealthSignal(eventIds.get(1), 1, 1, Instant.parse("2026-01-01T12:01:00.123Z"), gregor.dto.DeliveryOutcome.SUCCEEDED, null, null),
                new EndpointHealthSignal(eventIds.get(2), 1, 1, Instant.parse("2026-01-01T12:02:00.123Z"), gregor.dto.DeliveryOutcome.PERMANENT_FAILURE, null, null)
        );
    }

    @ParameterizedTest
    @EnumSource(InvalidRecord.class)
    void rejectsInvalidDeadLettersEvenPastDeadlineAndDoesNotAdvance(InvalidRecord invalidRecord) throws Exception {
        PinnedSchemaFixture pinnedSchemaFixture = Objects.equals(invalidRecord, InvalidRecord.MISSING_REFERENCE) ? PinnedSchemaFixture.register() : null;
        try (
                Input input = new Input(StreamKind.OCCURRENCE, TimestampType.CREATE_TIME);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), bean -> failPinnedLookup(bean, pinnedSchemaFixture))
        ) {
            UUID eventId = UUID.randomUUID();
            UUID followerId = UUID.randomUUID();
            byte[] valueBytes = input.value(eventId);
            Headers headers = new RecordHeaders().add("signing-secret", SIGNING_MARKER.getBytes(StandardCharsets.UTF_8));
            switch (invalidRecord) {
                case FRAME -> valueBytes[0] = 1;
                case HEADER_ONLY -> {
                    byte[] expectedDatum = Arrays.copyOfRange(valueBytes, 5, valueBytes.length);
                    try (KafkaAvroSerializer kafkaAvroSerializer = new KafkaAvroSerializer()) {
                        kafkaAvroSerializer.configure(Map.of("schema.registry.url", KafkaTestRecords.registryUrl(), "value.schema.id.serializer", "io.confluent.kafka.serializers.schema.id.HeaderSchemaIdSerializer"), false);
                        valueBytes = kafkaAvroSerializer.serialize(input.topic, headers, terminalRecord(eventId.toString(), 0));
                    }
                    Assertions.assertThat(valueBytes).containsExactly(expectedDatum);
                    Assertions.assertThat(headers).hasSize(2);
                }
                case MISSING_SCHEMA -> ByteBuffer.wrap(valueBytes).putInt(1, Integer.MAX_VALUE);
                case MISSING_REFERENCE -> {
                    PinnedSchemaFixture fixture = Objects.requireNonNull(pinnedSchemaFixture);
                    valueBytes = WebhookEnvelopeFixtures.frame(fixture.writerSchemaId(), fixture.datum(eventId.toString()));
                }
                case INCOMPATIBLE_SCHEMA -> {
                    int schemaId = DeadLetterTestRecords.register("gregor-it-incompatible", "{\"type\":\"string\",\"doc\":\"" + SCHEMA_MARKER + "\"}", List.of());
                    valueBytes = WebhookEnvelopeFixtures.frame(schemaId, new byte[]{0});
                }
                case TRAILING_DATUM -> valueBytes = Arrays.copyOf(valueBytes, valueBytes.length + 1);
                case EVENT_ID -> valueBytes = input.eventValue(PAYLOAD_MARKER, 0);
                case GENERATION -> valueBytes = input.eventValue(eventId.toString(), -1);
                case TIMESTAMP -> {
                }
            }
            RecordMetadata rejected = input.send(eventId, 0, EXPIRED_TIMESTAMP, valueBytes, headers);
            input.send(followerId, 0);
            input.start(
                    applicationContext,
                    exchange -> {
                        if (Objects.equals(invalidRecord, InvalidRecord.TIMESTAMP)) {
                            exchange.getMessage().setHeader(KafkaConstants.TIMESTAMP, -1L);
                        }
                    }
            );

            assertFailure(input.next(), rejected, invalidRecord.message);
            assertFailure(input.next(), rejected, invalidRecord.message);
            Assertions.assertThat(input.committed(partition(rejected))).isEqualTo(-1L);
            assertMissing(applicationContext, StreamKind.OCCURRENCE, eventId, followerId);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT key FROM system.local WHERE key = 'no-such-node'", "SELECT key FROM system.local", "SELECT key AS \"[applied]\" FROM system.local"})
    void doesNotCommitWithoutAnExplicitOccurrenceWriteResult(String query) throws Exception {
        AtomicInteger returnedResults = new AtomicInteger();
        try (
                Input input = new Input(StreamKind.OCCURRENCE, TimestampType.CREATE_TIME);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start(
                        "30d",
                        Clock.systemUTC(),
                        bean -> {
                            if (!(bean instanceof CqlSession cqlSession)) {
                                return bean;
                            }
                            CqlSession faultingSession = Mockito.spy(cqlSession);
                            Mockito.doAnswer(_ -> {
                                ResultSet resultSet = cqlSession.execute(SimpleStatement.newInstance(query));
                                returnedResults.incrementAndGet();
                                return resultSet;
                            }).when(faultingSession).execute(Mockito.<Statement<?>>argThat(BatchStatement.class::isInstance));
                            return faultingSession;
                        }
                )
        ) {
            UUID eventId = UUID.randomUUID();
            UUID followerId = UUID.randomUUID();
            RecordMetadata rejected = input.send(eventId, 0);
            input.send(followerId, 0);
            input.start(applicationContext);

            assertFailure(input.next(), rejected, StreamKind.OCCURRENCE.failureMessage);
            assertFailure(input.next(), rejected, StreamKind.OCCURRENCE.failureMessage);
            Assertions.assertThat(returnedResults.get()).isGreaterThanOrEqualTo(2);
            Assertions.assertThat(input.committed(partition(rejected))).isEqualTo(-1L);
            assertMissing(applicationContext, StreamKind.OCCURRENCE, eventId, followerId);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void doesNotCommitAnOccurrenceIdCollisionForAnotherGeneration(boolean generationAlreadyStored) throws Exception {
        UUID eventId = UUID.randomUUID();
        DeadLetterOccurrenceIds deadLetterOccurrenceIds = new DeadLetterOccurrenceIds();
        UUID occurrenceId = deadLetterOccurrenceIds.create(eventId);
        UUID laterOccurrenceId = deadLetterOccurrenceIds.create(eventId);
        try (
                Input input = new Input(StreamKind.OCCURRENCE, TimestampType.CREATE_TIME);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start(
                        "30d",
                        Clock.systemUTC(),
                        bean -> {
                            if (bean instanceof DeadLetterOccurrenceIds generator) {
                                DeadLetterOccurrenceIds spy = Mockito.spy(generator);
                                if (generationAlreadyStored) {
                                    Mockito.doReturn(occurrenceId, laterOccurrenceId, occurrenceId).when(spy).create(eventId);
                                } else {
                                    Mockito.doReturn(occurrenceId).when(spy).create(eventId);
                                }
                                return spy;
                            }
                            return bean;
                        }
                )
        ) {
            input.start(applicationContext);
            RecordMetadata original = input.send(eventId, 0);
            input.awaitCommit(original);
            assertSuccess(input.next(), original);
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence firstWrite = repository.findById(occurrenceId).orElseThrow();
            byte[] laterValue = input.eventValue(eventId.toString(), 1);
            if (generationAlreadyStored) {
                RecordMetadata later = input.send(eventId, 0, Instant.now(), laterValue, new RecordHeaders());
                input.awaitCommit(later);
                assertSuccess(input.next(), later);
                Assertions.assertThat(repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 1)).contains(repository.findById(laterOccurrenceId).orElseThrow());
            }
            Optional<DeadLetterOccurrence> priorLaterOccurrence = repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 1);
            RecordMetadata conflicting = input.send(eventId, 0, Instant.now(), laterValue, new RecordHeaders());
            UUID followerId = UUID.randomUUID();
            input.send(followerId, 0);
            assertFailure(input.next(), conflicting, "Dead-letter occurrence ID collision");
            assertFailure(input.next(), conflicting, "Dead-letter occurrence ID collision");

            Assertions.assertThat(input.committed(partition(conflicting))).isEqualTo(conflicting.offset());
            assertMissing(applicationContext, StreamKind.OCCURRENCE, followerId);
            Assertions.assertThat(repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 1)).isEqualTo(priorLaterOccurrence);
            Assertions.assertThat(repository.findById(occurrenceId)).contains(firstWrite);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).hasSize(generationAlreadyStored ? 2 : 1);
            Assertions.assertThat(cassandraTestRows.locatorRows(occurrenceId)).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("target_event_id")).isEqualTo(eventId);
                Assertions.assertThat(row.getInt("target_replay_count")).isZero();
            });
        }
    }

    private static PendingRecovery suspendWithPendingRecord(Input input, WriteFault writeFault, ConfigurableApplicationContext applicationContext) throws Exception {
        UUID trimmedId = UUID.randomUUID();
        UUID firstId = UUID.randomUUID();
        UUID followerId = UUID.randomUUID();
        UUID seededId = UUID.randomUUID();
        input.send(trimmedId, 0);
        RecordMetadata first = input.send(firstId, 0);
        TopicPartition topicPartition = partition(first);
        input.trimBefore(first);
        long seededOffset = first.offset() + 2;
        input.seed(topicPartition, seededOffset);
        input.start(applicationContext);

        try {
            writeFault.awaitReached();
            org.apache.camel.component.kafka.KafkaConsumer kafkaConsumer = input.camelConsumer(applicationContext);
            kafkaConsumer.suspend();
            Assertions.assertThat(input.committed(topicPartition)).isEqualTo(seededOffset);
            WriteSnapshot unacknowledgedWrite = null;
            if (writeFault.appliesBeforeFailure) {
                unacknowledgedWrite = captureWrite(applicationContext, input.streamKind, firstId, first);
            } else {
                assertMissing(applicationContext, input.streamKind, firstId);
            }
            writeFault.release();
            assertFailure(input.next(), first, input.streamKind.failureMessage);
            awaitPaused(kafkaConsumer);
            Assertions.assertThat(input.committed(topicPartition)).isEqualTo(seededOffset);

            RecordMetadata follower = input.send(followerId, 0);
            RecordMetadata seeded = input.send(seededId, 0);
            Assertions.assertThat(follower.offset()).isEqualTo(first.offset() + 1);
            Assertions.assertThat(seeded.offset()).isEqualTo(seededOffset);
            assertMissing(applicationContext, input.streamKind, followerId, seededId);
            return new PendingRecovery(trimmedId, firstId, first, followerId, follower, seededId, seeded, unacknowledgedWrite);
        } finally {
            writeFault.release();
        }
    }

    private static GenericRecord terminalRecord(String eventId, int generation) {
        GenericRecord genericRecord = DeadLetterTestRecords.terminalDatum(eventId, generation, null);
        genericRecord.put("payload", ByteBuffer.wrap(PAYLOAD_MARKER.getBytes(StandardCharsets.UTF_8)));
        return genericRecord;
    }

    private static Object failPinnedLookup(Object bean, PinnedSchemaFixture pinnedSchemaFixture) {
        if (bean instanceof RestService restService && Objects.nonNull(pinnedSchemaFixture)) {
            RestService spy = Mockito.spy(restService);
            try {
                Mockito.doThrow(new RestClientException(SCHEMA_MARKER, 404, 40402)).when(spy).getVersion(pinnedSchemaFixture.referenceSubject(), 1);
                return spy;
            } catch (Exception exception) {
                throw new AssertionError("Could not install pinned-version fault", exception);
            }
        }
        return bean;
    }

    private static void assertSuccess(Observation observation, RecordMetadata recordMetadata) {
        Assertions.assertThat(observation).isEqualTo(Observation.success(recordMetadata));
    }

    private static void assertFailure(Observation observation, RecordMetadata recordMetadata, String message) {
        Assertions.assertThat(observation.topicPartition()).isEqualTo(partition(recordMetadata));
        Assertions.assertThat(observation.offset()).isEqualTo(recordMetadata.offset());
        Assertions.assertThat(observation.failure()).hasMessage(message).hasNoCause();
        Assertions.assertThat(observation.failure().getSuppressed()).isEmpty();
        Assertions.assertThat(observation.failure().toString()).doesNotContain(PAYLOAD_MARKER, SCHEMA_MARKER, SIGNING_MARKER);
    }

    private static Object snapshot(ConfigurableApplicationContext applicationContext, StreamKind streamKind, UUID eventId) {
        if (Objects.equals(streamKind, StreamKind.ATTEMPT)) {
            return LiveTestApplication.rows(applicationContext).attempts(eventId.toString(), "*").stream().findFirst().orElse(null);
        }
        return applicationContext.getBean(DeadLetterOccurrenceRepository.class).findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0).orElse(null);
    }

    private static WriteSnapshot captureWrite(ConfigurableApplicationContext applicationContext, StreamKind streamKind, UUID eventId, RecordMetadata recordMetadata) {
        CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
        Object storedRecord = snapshot(applicationContext, streamKind, eventId);
        Assertions.assertThat(storedRecord).isNotNull();
        if (storedRecord instanceof DeadLetterOccurrence occurrence) {
            Instant recordTime = Instant.ofEpochMilli(recordMetadata.timestamp());
            Assertions.assertThat(occurrence.deadLetteredAt()).isEqualTo(recordTime);
            Assertions.assertThat(occurrence.expiresAt()).isEqualTo(recordTime.plus(Duration.ofDays(30)));
            List<WrittenCell> writtenCells = List.of(
                    WrittenCell.expiring(cassandraTestRows.canonicalRows(eventId).getFirst()),
                    WrittenCell.expiring(cassandraTestRows.locatorRows(occurrence.occurrenceId()).getFirst())
            );
            return new WriteSnapshot(storedRecord, writtenCells);
        }
        List<Map<String, Object>> attemptRows = cassandraTestRows.attempts(eventId.toString(), "attempt_number, TTL(attempt_id) AS ttl, WRITETIME(attempt_id) AS written_at");
        Assertions.assertThat(attemptRows).singleElement().satisfies(attempt -> Assertions.assertThat(attempt).containsEntry("attempt_number", 1).containsEntry("ttl", null));
        Long writeTime = (Long) attemptRows.getFirst().get("written_at");
        Assertions.assertThat(writeTime).isNotNull().isPositive();
        return new WriteSnapshot(storedRecord, List.of(new WrittenCell(writeTime, null)));
    }

    private static void assertMissing(ConfigurableApplicationContext applicationContext, StreamKind streamKind, UUID... eventIds) {
        for (UUID eventId : eventIds) {
            if (Objects.equals(streamKind, StreamKind.OCCURRENCE)) {
                Assertions.assertThat(LiveTestApplication.rows(applicationContext).canonicalRows(eventId)).isEmpty();
            } else {
                Assertions.assertThat(snapshot(applicationContext, streamKind, eventId)).isNull();
            }
        }
    }

    private static void awaitGate(CountDownLatch countDownLatch, String description) {
        try {
            Assertions.assertThat(countDownLatch.await(20, TimeUnit.SECONDS)).as(description).isTrue();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(description, exception);
        }
    }

    private static void awaitPaused(org.apache.camel.component.kafka.KafkaConsumer kafkaConsumer) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(15);
        while (Instant.now().isBefore(deadline) && !kafkaConsumer.isKafkaPaused()) {
            Thread.sleep(50);
        }
        Assertions.assertThat(kafkaConsumer.isKafkaPaused()).as("persistence consumer paused").isTrue();
    }

    private static TopicPartition partition(RecordMetadata recordMetadata) {
        return new TopicPartition(recordMetadata.topic(), recordMetadata.partition());
    }

    private enum SameProcessRecovery {
        RESUME, RECONNECT
    }

    private enum StreamKind {
        ATTEMPT("persist-delivery-attempt", "Delivery attempt persistence not confirmed"), OCCURRENCE(DeadLetterTestRecords.GROUP_ID, "Dead-letter occurrence persistence not confirmed");

        private final String topic;
        private final String failureMessage;

        StreamKind(String topic, String failureMessage) {
            this.topic = topic;
            this.failureMessage = failureMessage;
        }
    }

    private enum InvalidRecord {
        FRAME("Confluent Avro value framing is malformed"),
        HEADER_ONLY("Confluent Avro value framing is malformed"),
        MISSING_SCHEMA("Avro writer schema could not be resolved"),
        MISSING_REFERENCE("Avro writer schema could not be resolved"),
        INCOMPATIBLE_SCHEMA("Webhook envelope writer schema is incompatible"),
        TRAILING_DATUM("Webhook envelope datum is malformed"),
        EVENT_ID("Webhook envelope event ID must be a UUID"),
        GENERATION("Dead-letter replay count must be nonnegative"),
        TIMESTAMP("Dead-letter Kafka record timestamp must be nonnegative epoch milliseconds");

        private final String message;

        InvalidRecord(String message) {
            this.message = message;
        }
    }

    private record Observation(TopicPartition topicPartition, long offset, Throwable failure) {

        private static Observation success(RecordMetadata recordMetadata) {
            return new Observation(partition(recordMetadata), recordMetadata.offset(), null);
        }
    }

    private record ExpectedRecord(RecordMetadata recordMetadata, UUID retainedId, UUID skippedId) {}

    private record PendingRecovery(
            UUID trimmedId,
            UUID firstId,
            RecordMetadata first,
            UUID followerId,
            RecordMetadata follower,
            UUID seededId,
            RecordMetadata seeded,
            WriteSnapshot unacknowledgedWrite
    ) {}

    private record WriteSnapshot(Object record, List<WrittenCell> writtenCells) {

        void assertUnchangedFrom(WriteSnapshot firstWrite) {
            Assertions.assertThat(this.record).isEqualTo(firstWrite.record());
            Assertions.assertThat(this.writtenCells).zipSatisfy(firstWrite.writtenCells(), WrittenCell::assertUnchangedFrom);
        }
    }

    private record WrittenCell(long writeTime, @Nullable Integer ttl) {

        void assertUnchangedFrom(WrittenCell firstCell) {
            Assertions.assertThat(this.writeTime).isEqualTo(firstCell.writeTime);
            if (Objects.isNull(firstCell.ttl)) {
                Assertions.assertThat(this.ttl).isNull();
            } else {
                Assertions.assertThat(this.ttl).isNotNull().isLessThanOrEqualTo(firstCell.ttl);
            }
        }

        static WrittenCell expiring(Row row) {
            int ttl = row.getInt("ttl");
            Assertions.assertThat(ttl).isPositive();
            return new WrittenCell(row.getLong("written_at"), ttl);
        }
    }

    private static final class WriteFault implements AutoCloseable {

        private final StreamKind streamKind;
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicBoolean firstWrite = new AtomicBoolean(true);
        private final AtomicBoolean failConfirmation = new AtomicBoolean();
        private final boolean appliesBeforeFailure;

        private WriteFault(StreamKind streamKind, boolean appliesBeforeFailure) {
            this.streamKind = streamKind;
            this.appliesBeforeFailure = appliesBeforeFailure;
        }

        Object decorateSession(Object bean) {
            if (!(bean instanceof CqlSession cqlSession)) {
                return bean;
            }
            CqlSession faultingSession = Mockito.spy(cqlSession);
            Mockito.doAnswer(invocation -> {
                Statement<?> statement = invocation.getArgument(0);
                boolean conditionalWrite = Objects.equals(this.streamKind, StreamKind.ATTEMPT) ? Strings.CI.startsWith(CassandraTestRows.cql(statement), "INSERT") : statement instanceof BatchStatement;
                if (conditionalWrite && this.firstWrite.compareAndSet(true, false)) {
                    if (this.appliesBeforeFailure) {
                        Object result = invocation.callRealMethod();
                        this.failConfirmation.set(true);
                        return result;
                    }
                    throw this.pendingFailure();
                }
                if (CassandraTestRows.isSelect(statement) && this.failConfirmation.compareAndSet(true, false)) {
                    throw this.pendingFailure();
                }
                return invocation.callRealMethod();
            }).when(faultingSession).execute(Mockito.<Request>argThat(Statement.class::isInstance), Mockito.any());
            return faultingSession;
        }

        private DriverTimeoutException pendingFailure() {
            this.reached.countDown();
            awaitGate(this.released, "release pending persistence");
            DriverTimeoutException exception = new DriverTimeoutException("private Cassandra detail " + PAYLOAD_MARKER);
            exception.addSuppressed(new IllegalStateException(SCHEMA_MARKER + SIGNING_MARKER));
            return exception;
        }

        void awaitReached() {
            awaitGate(this.reached, "pending Cassandra write");
        }

        void release() {
            this.released.countDown();
        }

        @Override
        public void close() {
            this.release();
        }
    }

    private static final class Input implements AutoCloseable {

        private final StreamKind streamKind;
        private final AdminClient adminClient = KafkaTestRecords.adminClient();
        private final KafkaProducer<String, Object> kafkaProducer = KafkaTestRecords.confluentProducer();
        private final KafkaProducer<String, byte[]> rawKafkaProducer = KafkaTestRecords.rawProducer();
        private final BlockingQueue<Observation> observations = new LinkedBlockingQueue<>();

        private final String topic = "gregor-it-persistence-" + UUID.randomUUID();
        private final String routeId;
        private final int writerSchemaId;

        private Input(StreamKind streamKind, TimestampType timestampType) throws Exception {
            this.streamKind = streamKind;
            this.routeId = KafkaTestRecords.consumerRoute(streamKind.topic);
            this.writerSchemaId = Objects.equals(streamKind, StreamKind.OCCURRENCE) ? DeadLetterTestRecords.registerCurrent() : 0;
            NewTopic newTopic = new NewTopic(this.topic, 3, (short) 1).configs(Map.of(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, timestampType.toString(), TopicConfig.MESSAGE_TIMESTAMP_BEFORE_MAX_MS_CONFIG, Long.toString(Long.MAX_VALUE)));
            this.adminClient.createTopics(List.of(newTopic)).all().get(15, TimeUnit.SECONDS);
        }

        void start(ConfigurableApplicationContext applicationContext) throws Exception {
            this.start(
                    applicationContext, _ -> {
                    }
            );
        }

        void start(ConfigurableApplicationContext applicationContext, Consumer<Exchange> adjustExchange) throws Exception {
            CamelContext camelContext = applicationContext.getBean(CamelContext.class);
            Model model = camelContext.getCamelContextExtension().getContextPlugin(Model.class);
            String originalUri = model.getRouteDefinition(this.routeId).getInput().getEndpointUri();
            Assertions.assertThat(originalUri).startsWith("kafka:" + this.streamKind.topic + "?").contains("kafkaClientFactory=");
            String consumerUri = originalUri.replace(this.streamKind.topic, this.topic);
            AdviceWith.adviceWith(
                    camelContext,
                    this.routeId,
                    false,
                    advice -> {
                        advice.replaceFromWith(consumerUri);
                        advice.weaveAddFirst().process(exchange -> {
                            adjustExchange.accept(exchange);
                            exchange.getUnitOfWork().addSynchronization(new Synchronization() {
                                @Override
                                public void onComplete(@NonNull Exchange completedExchange) {
                                    Input.this.observe(completedExchange, null);
                                }

                                @Override
                                public void onFailure(@NonNull Exchange failedExchange) {
                                    Input.this.observe(failedExchange, failedExchange.getException());
                                }
                            });
                        });
                    }
            );
            camelContext.start();
            camelContext.getRouteController().startRoute(this.routeId);
        }

        void reconnect(ConfigurableApplicationContext applicationContext) throws Exception {
            RouteController routeController = applicationContext.getBean(CamelContext.class).getRouteController();
            Assertions.assertThat(routeController.stopRoute(this.routeId, 10, TimeUnit.SECONDS, false)).isTrue();
            routeController.startRoute(this.routeId);
        }

        org.apache.camel.component.kafka.KafkaConsumer camelConsumer(ConfigurableApplicationContext applicationContext) {
            return (org.apache.camel.component.kafka.KafkaConsumer) applicationContext.getBean(CamelContext.class).getRoute(this.routeId).getConsumer();
        }

        private void observe(Exchange exchange, Throwable failure) {
            int partition = exchange.getMessage().getHeader(KafkaConstants.PARTITION, Integer.class);
            long offset = exchange.getMessage().getHeader(KafkaConstants.OFFSET, Long.class);
            this.observations.add(new Observation(new TopicPartition(this.topic, partition), offset, failure));
        }

        Observation next() throws InterruptedException {
            Observation observation = this.observations.poll(20, TimeUnit.SECONDS);
            Assertions.assertThat(observation).as("persistence route completion").isNotNull();
            return observation;
        }

        RecordMetadata send(UUID eventId, int partition) throws Exception {
            if (Objects.equals(this.streamKind, StreamKind.ATTEMPT)) {
                return this.sendAttempt(partition, DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId.toString(), 1, null));
            }
            return this.send(eventId, partition, Instant.now().truncatedTo(ChronoUnit.MILLIS), this.value(eventId), new RecordHeaders());
        }

        RecordMetadata sendAttempt(int partition, DeliveryAttempt deliveryAttempt) throws Exception {
            return this.kafkaProducer.send(new ProducerRecord<>(this.topic, partition, deliveryAttempt.getEventId(), deliveryAttempt)).get(15, TimeUnit.SECONDS);
        }

        RecordMetadata sendDuplicate(UUID eventId, RecordMetadata recordMetadata) throws Exception {
            if (Objects.equals(this.streamKind, StreamKind.ATTEMPT)) {
                return this.sendAttempt(recordMetadata.partition(), DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId.toString(), 1, new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, null)));
            }
            GenericRecord duplicate = DeadLetterTestRecords.terminalDatum(eventId.toString(), 0, null);
            byte[] valueBytes = WebhookEnvelopeFixtures.frame(this.writerSchemaId, WebhookEnvelopeFixtures.writeDatum(duplicate));
            return this.send(eventId, recordMetadata.partition(), Instant.ofEpochMilli(recordMetadata.timestamp()).minusMillis(1), valueBytes, new RecordHeaders());
        }

        byte[] value(UUID eventId) throws Exception {
            return this.eventValue(eventId.toString(), 0);
        }

        byte[] eventValue(String eventId, int generation) throws Exception {
            return WebhookEnvelopeFixtures.frame(this.writerSchemaId, WebhookEnvelopeFixtures.writeDatum(terminalRecord(eventId, generation)));
        }

        RecordMetadata send(UUID eventId, int partition, Instant timestamp, byte[] valueBytes, Headers headers) throws Exception {
            return DeadLetterTestRecords.send(this.rawKafkaProducer, new TopicPartition(this.topic, partition), timestamp, eventId.toString(), valueBytes, headers);
        }

        void seed(TopicPartition topicPartition, long offset) throws Exception {
            this.adminClient.alterConsumerGroupOffsets(this.topic, Map.of(topicPartition, new OffsetAndMetadata(offset))).all().get(10, TimeUnit.SECONDS);
        }

        void awaitEmptyGroup() throws Exception {
            Instant deadline = Instant.now().plusSeconds(60);
            while (Instant.now().isBefore(deadline)) {
                GroupState groupState = this.adminClient.describeConsumerGroups(List.of(this.topic)).all().get(5, TimeUnit.SECONDS).get(this.topic).groupState();
                if (Objects.equals(groupState, GroupState.EMPTY)) {
                    return;
                }
                Thread.sleep(50);
            }
            throw new AssertionError("Consumer group did not become empty: " + this.topic);
        }

        void trimBefore(RecordMetadata recordMetadata) throws Exception {
            this.adminClient.deleteRecords(Map.of(partition(recordMetadata), RecordsToDelete.beforeOffset(recordMetadata.offset()))).all().get(10, TimeUnit.SECONDS);
        }

        long committed(TopicPartition topicPartition) throws Exception {
            return KafkaTestRecords.committedOffset(this.adminClient, this.topic, topicPartition);
        }

        void awaitCommit(RecordMetadata recordMetadata) throws Exception {
            Instant deadline = Instant.now().plusSeconds(20);
            while (Instant.now().isBefore(deadline)) {
                if (this.committed(partition(recordMetadata)) >= recordMetadata.offset() + 1) {
                    return;
                }
                Thread.sleep(50);
            }
            throw new AssertionError("Offset was not committed for " + recordMetadata.topic() + ":" + recordMetadata.offset());
        }

        @Override
        public void close() throws Exception {
            try (AdminClient _ = this.adminClient; KafkaProducer<String, Object> _ = this.kafkaProducer; KafkaProducer<String, byte[]> _ = this.rawKafkaProducer) {
                this.adminClient.deleteTopics(List.of(this.topic)).all().get(10, TimeUnit.SECONDS);
            }
        }
    }
}
