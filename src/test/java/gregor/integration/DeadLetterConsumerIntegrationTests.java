package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.model.Model;
import org.apache.camel.spi.Synchronization;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.NonNull;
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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

class DeadLetterConsumerIntegrationTests {

    private static final String PAYLOAD_MARKER = "private-payload-marker";
    private static final String SCHEMA_MARKER = "private-raw-schema-marker";
    private static final String SIGNING_MARKER = "whsec_private_header_marker";
    private static final Instant EXPIRED_TIMESTAMP = Instant.EPOCH;

    @ParameterizedTest
    @CsvSource({"ATTEMPT, false", "ATTEMPT, true", "OCCURRENCE, false", "OCCURRENCE, true"})
    void resumesThePendingRowBeforeAReadableBeyondEndCommit(StreamKind streamKind, boolean appliesBeforeFailure) throws Exception {
        try (
                Input input = new Input(streamKind, TimestampType.CREATE_TIME);
                WriteFault writeFault = new WriteFault(streamKind, appliesBeforeFailure);
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), writeFault::decorateSession)
        ) {
            UUID trimmedId = UUID.randomUUID();
            UUID firstId = UUID.randomUUID();
            UUID followerId = UUID.randomUUID();
            UUID seededId = UUID.randomUUID();
            input.send(trimmedId, 0);
            RecordMetadata first = input.send(firstId, 0);
            TopicPartition topicPartition = partition(first);
            input.trimBefore(first);
            input.seed(topicPartition, first.offset() + 2);
            input.start(
                    applicationContext,
                    _ -> {
                    }
            );

            writeFault.awaitReached();
            org.apache.camel.component.kafka.KafkaConsumer consumer = input.camelConsumer(applicationContext);
            consumer.suspend();
            try {
                RecordMetadata follower = input.send(followerId, 0);
                RecordMetadata seeded = input.send(seededId, 0);
                Assertions.assertThat(seeded.offset()).isEqualTo(first.offset() + 2);
                Assertions.assertThat(input.committed(topicPartition)).isEqualTo(seeded.offset());
                Object unacknowledgedWrite = snapshot(applicationContext, streamKind, firstId);
                Assertions.assertThat(Objects.nonNull(unacknowledgedWrite)).isEqualTo(appliesBeforeFailure);
                assertMissing(applicationContext, streamKind, followerId, seededId);
                writeFault.release();
                assertFailure(input.next(), first, streamKind.failureMessage);
                awaitPaused(consumer);
                Assertions.assertThat(input.committed(topicPartition)).isEqualTo(seeded.offset());
                assertMissing(applicationContext, streamKind, followerId, seededId);

                consumer.resume();
                assertSuccess(input.next(), first);
                assertSuccess(input.next(), follower);
                assertSuccess(input.next(), seeded);
                input.awaitCommit(seeded);
                assertMissing(applicationContext, streamKind, trimmedId);
                if (appliesBeforeFailure) {
                    Assertions.assertThat(snapshot(applicationContext, streamKind, firstId)).isEqualTo(unacknowledgedWrite);
                }
                for (UUID eventId : List.of(firstId, followerId, seededId)) {
                    Assertions.assertThat(snapshot(applicationContext, streamKind, eventId)).isNotNull();
                }
            } finally {
                writeFault.release();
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
            Object firstWrite;
            try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
                input.start(
                        applicationContext,
                        exchange -> {
                            if (Objects.equals(exchange.getMessage().getHeader(KafkaConstants.OFFSET), pending.offset())) {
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
                    firstWrite = snapshot(applicationContext, streamKind, pendingId);
                    Assertions.assertThat(firstWrite).isNotNull();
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
                input.start(
                        restartedApplicationContext,
                        _ -> {
                        }
                );
                assertSuccess(input.next(), pending);
                assertSuccess(input.next(), follower);
                input.awaitCommit(follower);
                Assertions.assertThat(snapshot(restartedApplicationContext, streamKind, pendingId)).isEqualTo(firstWrite);
                Assertions.assertThat(snapshot(restartedApplicationContext, streamKind, followerId)).isNotNull();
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

            input.start(
                    applicationContext,
                    _ -> {
                    }
            );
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
    void storesBrokerAppendTimeAndSkipsAValidExpiredRecord() throws Exception {
        try (Input input = new Input(StreamKind.OCCURRENCE, TimestampType.LOG_APPEND_TIME); ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            UUID eventId = UUID.randomUUID();
            RecordMetadata recordMetadata = input.send(eventId, 0, EXPIRED_TIMESTAMP, input.value(eventId), new RecordHeaders());
            TopicPartition topicPartition = partition(recordMetadata);
            try (KafkaConsumer<String, byte[]> kafkaConsumer = KafkaTestRecords.rawConsumer(Map.of(topicPartition, recordMetadata.offset()))) {
                var consumerRecord = KafkaTestRecords.awaitRawRecord(kafkaConsumer, topicPartition, recordMetadata.offset());
                Assertions.assertThat(consumerRecord.timestampType()).isEqualTo(TimestampType.LOG_APPEND_TIME);
                input.start(
                        applicationContext,
                        _ -> {
                        }
                );
                input.awaitCommit(recordMetadata);
                DeadLetterOccurrence occurrence = (DeadLetterOccurrence) snapshot(applicationContext, StreamKind.OCCURRENCE, eventId);
                Assertions.assertThat(occurrence.deadLetteredAt()).isEqualTo(Instant.ofEpochMilli(consumerRecord.timestamp())).isAfter(EXPIRED_TIMESTAMP);
            }
        }
        try (Input input = new Input(StreamKind.OCCURRENCE, TimestampType.CREATE_TIME); ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            UUID eventId = UUID.randomUUID();
            RecordMetadata recordMetadata = input.send(eventId, 0, EXPIRED_TIMESTAMP, input.value(eventId), new RecordHeaders());
            input.start(
                    applicationContext,
                    _ -> {
                    }
            );
            assertSuccess(input.next(), recordMetadata);
            input.awaitCommit(recordMetadata);
            Assertions.assertThat(applicationContext.getBeanFactory().containsSingleton("cassandraStore")).isFalse();
            String[] sessionBeanNames = applicationContext.getBeanNamesForType(CqlSession.class);
            Assertions.assertThat(sessionBeanNames).singleElement().satisfies(sessionBeanName -> Assertions.assertThat(applicationContext.getBeanFactory().containsSingleton(sessionBeanName)).isFalse());
            assertMissing(applicationContext, StreamKind.OCCURRENCE, eventId);
        }
    }

    @ParameterizedTest
    @EnumSource(InvalidRecord.class)
    void rejectsInvalidDeadLettersEvenPastDeadlineAndDoesNotAdvance(InvalidRecord invalidRecord) throws Exception {
        PinnedSchemaFixture pinnedSchemaFixture = invalidRecord == InvalidRecord.MISSING_REFERENCE ? PinnedSchemaFixture.register() : null;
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
                        if (invalidRecord == InvalidRecord.TIMESTAMP) {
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
    @ValueSource(strings = {
            "SELECT key FROM system.local WHERE key = 'no-such-node'",
            "SELECT key FROM system.local",
            "SELECT key AS \"[applied]\" FROM system.local"
    })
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
            input.start(
                    applicationContext,
                    _ -> {
                    }
            );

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
            input.start(
                    applicationContext,
                    _ -> {
                    }
            );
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
                Assertions.assertThat(repository.findByEventIdAndReplayCount(eventId, 1)).contains(repository.findById(laterOccurrenceId).orElseThrow());
            }
            var priorLaterOccurrence = repository.findByEventIdAndReplayCount(eventId, 1);
            RecordMetadata conflicting = input.send(eventId, 0, Instant.now(), laterValue, new RecordHeaders());
            assertFailure(input.next(), conflicting, "Dead-letter occurrence ID collision");
            assertFailure(input.next(), conflicting, "Dead-letter occurrence ID collision");

            Assertions.assertThat(input.committed(partition(conflicting))).isEqualTo(conflicting.offset());
            Assertions.assertThat(repository.findByEventIdAndReplayCount(eventId, 1)).isEqualTo(priorLaterOccurrence);
            Assertions.assertThat(repository.findById(occurrenceId)).contains(firstWrite);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).hasSize(generationAlreadyStored ? 2 : 1);
            Assertions.assertThat(cassandraTestRows.locatorRows(occurrenceId)).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("event_id")).isEqualTo(eventId);
                Assertions.assertThat(row.getInt("target_replay_count")).isZero();
            });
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
        if (streamKind == StreamKind.ATTEMPT) {
            return LiveTestApplication.rows(applicationContext).attempts(eventId.toString(), "*").stream().findFirst().orElse(null);
        }
        return applicationContext.getBean(DeadLetterOccurrenceRepository.class).findByEventIdAndReplayCount(eventId, 0).orElse(null);
    }

    private static void assertMissing(ConfigurableApplicationContext applicationContext, StreamKind streamKind, UUID... eventIds) {
        for (UUID eventId : eventIds) {
            if (streamKind == StreamKind.OCCURRENCE) {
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

    private enum StreamKind {
        ATTEMPT("persist-delivery-attempt", "Delivery attempt persistence not confirmed"),
        OCCURRENCE(DeadLetterTestRecords.GROUP_ID, "Dead-letter occurrence persistence not confirmed");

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

    private static final class WriteFault implements AutoCloseable {

        private final StreamKind streamKind;
        private final CountDownLatch reached = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicBoolean failNextWrite = new AtomicBoolean(true);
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
                if (this.failNextWrite.compareAndSet(true, false)) {
                    if (this.appliesBeforeFailure) {
                        invocation.callRealMethod();
                    }
                    this.reached.countDown();
                    awaitGate(this.released, "release pending write");
                    throw new DriverTimeoutException(PAYLOAD_MARKER + SCHEMA_MARKER + SIGNING_MARKER);
                }
                return invocation.callRealMethod();
            }).when(faultingSession).execute(Mockito.<Statement<?>>argThat(statement -> this.streamKind == StreamKind.ATTEMPT ? statement instanceof BoundStatement : statement instanceof BatchStatement));
            return faultingSession;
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
            this.writerSchemaId = streamKind == StreamKind.OCCURRENCE ? DeadLetterTestRecords.registerCurrent() : 0;
            NewTopic newTopic = new NewTopic(this.topic, 3, (short) 1).configs(Map.of(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, timestampType.toString(), TopicConfig.MESSAGE_TIMESTAMP_BEFORE_MAX_MS_CONFIG, Long.toString(Long.MAX_VALUE)));
            this.adminClient.createTopics(List.of(newTopic)).all().get(15, TimeUnit.SECONDS);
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
            if (this.streamKind == StreamKind.ATTEMPT) {
                Object deliveryAttempt = DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId.toString(), 1, "{}");
                return this.kafkaProducer.send(new ProducerRecord<>(this.topic, partition, eventId.toString(), deliveryAttempt)).get(15, TimeUnit.SECONDS);
            }
            return this.send(eventId, partition, Instant.now().truncatedTo(ChronoUnit.MILLIS), this.value(eventId), new RecordHeaders());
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
