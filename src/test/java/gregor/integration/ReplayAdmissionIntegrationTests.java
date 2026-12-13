package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.ReplayCommandRepository;
import gregor.service.DeadLetterOccurrenceService;
import gregor.service.ReplayRelayService;
import org.apache.avro.SchemaParser;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

class ReplayAdmissionIntegrationTests {

    private static final Instant DEAD_LETTERED_AT = Instant.parse("2026-12-05T12:00:00.122Z");
    private static final Instant DEADLINE = Instant.parse("2026-12-05T12:00:00.123456789Z");
    private static final Instant BEFORE_DEADLINE = Instant.parse("2026-12-05T12:00:00.123456788Z");
    private static final String RETENTION = "PT0.001456789S";
    private static final String PRIVATE_DRIVER_DETAIL = "private conditional write detail";

    private final Clock clock = Mockito.mock(Clock.class);
    private final AtomicReference<Instant> now = new AtomicReference<>(DEAD_LETTERED_AT.minusSeconds(60));
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void retainsWriterOnlyBytesThroughAdmissionAndPendingCommandReads() throws Exception {
        UUID eventId = UUID.randomUUID();
        String schemaJson = WebhookEnvelopeFixtures.currentSchemaJsonWith("{\"name\":\"writerMarker\",\"type\":\"boolean\"}");
        int writerSchemaId = DeadLetterTestRecords.register("gregor-it-pending-" + eventId, schemaJson, List.of());
        GenericRecord genericRecord = WebhookEnvelopeFixtures.genericEvent(SchemaParser.parseSingle(schemaJson), eventId.toString(), 2, null);
        genericRecord.put("writerMarker", true);
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(genericRecord);
        datumBytes[datumBytes.length - 1] = 2; // Noncanonical writer-only boolean must survive unchanged.
        StoredWebhookEnvelope expectedStoredWebhookEnvelope = new StoredWebhookEnvelope(writerSchemaId, datumBytes);
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveReplayApplication application = this.start(replayTestStore)
        ) {
            application.get(DeadLetterOccurrenceService.class).persistKafkaRecord(WebhookEnvelopeFixtures.frame(writerSchemaId, datumBytes), DEAD_LETTERED_AT.toEpochMilli());
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = application.get(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence deadLetterOccurrence = deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 2).orElseThrow();
            Assertions.assertThat(deadLetterOccurrence.storedWebhookEnvelope()).isEqualTo(expectedStoredWebhookEnvelope);
            UUID commandId = this.acceptedCommand(application.post(deadLetterOccurrence.occurrenceId()), eventId.toString());
            Row row = pendingCommand(application, deadLetterOccurrence.occurrenceId());
            assertCommand(row, deadLetterOccurrence, commandId, writerSchemaId, datumBytes);
            Assertions.assertThat(application.get(ReplayCommandRepository.class).readPending(row).storedWebhookEnvelope()).isEqualTo(expectedStoredWebhookEnvelope);
            Assertions.assertThat(deadLetterOccurrenceRepository.findLatestByDeliveryKey(deadLetterOccurrence.deliveryKey())).contains(deadLetterOccurrence);

            try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
                ReplayTestStore.ensureSourceTopic(adminClient);
                Map<TopicPartition, Long> sourceOffsets = KafkaTestRecords.endOffsets(adminClient, "webhook-events");
                try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(sourceOffsets)) {
                    application.get(ReplayRelayService.class).relayPending();
                    WebhookEvent replayWebhookEvent = (WebhookEvent) KafkaTestRecords.awaitRecord(kafkaConsumer, eventId.toString()).value();
                    Assertions.assertThat(replayWebhookEvent.getReplayCommandId()).isEqualTo(commandId.toString());
                    Assertions.assertThat(replayWebhookEvent.getReplayCount()).isEqualTo(3);
                    Assertions.assertThat(replayWebhookEvent.getPayload()).isEqualTo(ByteBuffer.wrap(new byte[]{0x7b, 0x20, 0x7d}));
                }
            }
        }
    }

    @Test
    void acceptsOneConcurrentRequestPerExactOccurrenceWithoutChangingSourceOrLocatorCells() throws Exception {
        String eventId = UUID.randomUUID().toString();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        CountDownLatch admissionsReady = new CountDownLatch(2);
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveReplayApplication application = new LiveReplayApplication(RETENTION, this.clock(), gateTwoAdmissions(admissionsReady), replayTestStore.option())
        ) {
            WebhookEvent webhookEvent = event(eventId);
            WebhookEvent otherEndpointEvent = WebhookEvent.newBuilder(webhookEvent).setEndpointId(UUID.randomUUID().toString()).build();
            DeadLetterOccurrence first = ReplayTestStore.persist(application, webhookEvent, DEAD_LETTERED_AT, writerSchemaId);
            DeadLetterOccurrence other = ReplayTestStore.persist(application, otherEndpointEvent, DEAD_LETTERED_AT, writerSchemaId);
            Assertions.assertThat(first.occurrenceId()).isNotEqualTo(other.occurrenceId());
            Assertions.assertThat(first.expiresAt()).isEqualTo(DEADLINE);
            int observedSecond = Math.toIntExact(Instant.now().getEpochSecond());
            List<RetainedCell> initialCells = retainedCells(application, first, observedSecond);
            Assertions.assertThat(initialCells).allSatisfy(cell -> Assertions.assertThat(cell.ttl()).isPositive());
            this.now.set(BEFORE_DEADLINE);

            MockHttpServletResponse firstResponse;
            MockHttpServletResponse secondResponse;
            try (ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<MockHttpServletResponse> firstRequest = executorService.submit(() -> application.post(first.occurrenceId()));
                Future<MockHttpServletResponse> secondRequest = executorService.submit(() -> application.post(first.occurrenceId()));
                firstResponse = firstRequest.get(15, TimeUnit.SECONDS);
                secondResponse = secondRequest.get(15, TimeUnit.SECONDS);
            }

            Assertions.assertThat(List.of(firstResponse.getStatus(), secondResponse.getStatus())).containsExactlyInAnyOrder(202, 409);
            MockHttpServletResponse acceptedResponse = firstResponse.getStatus() == 202 ? firstResponse : secondResponse;
            this.assertProblem(firstResponse.getStatus() == 409 ? firstResponse : secondResponse, 409);
            UUID replayCommandId = this.acceptedCommand(acceptedResponse, eventId);
            Assertions.assertThat(retainedCells(application, first, observedSecond)).containsExactlyElementsOf(initialCells);
            Row command = pendingCommand(application, first.occurrenceId());
            assertCommand(command, first, replayCommandId, writerSchemaId, WebhookEnvelopeFixtures.writeDatum(webhookEvent));
            assertRetainedOccurrence(application, first);
            Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), other.occurrenceId())).isEmpty();
            assertRetainedOccurrence(application, other);
            UUID otherCommandId = this.acceptedCommand(application.post(other.occurrenceId()), eventId);
            Assertions.assertThat(otherCommandId).isNotEqualTo(replayCommandId);
            assertCommand(pendingCommand(application, other.occurrenceId()), other, otherCommandId, writerSchemaId, WebhookEnvelopeFixtures.writeDatum(otherEndpointEvent));
            assertRetainedOccurrence(application, other);
            Assertions.assertThat(pendingCommand(application, first.occurrenceId()).getUuid("replay_command_id")).isEqualTo(replayCommandId);
            Assertions.assertThat(application.rows().attempts(first.deliveryKey(), "attempt_id")).isEmpty();
            Assertions.assertThat(application.rows().attempts(other.deliveryKey(), "attempt_id")).isEmpty();

            this.now.set(DEADLINE);
            this.assertProblem(application.post(first.occurrenceId()), 404);
            this.now.set(DEADLINE.plusNanos(1));
            this.assertProblem(application.post(other.occurrenceId()), 404);
            this.assertProblem(application.post(UUID.randomUUID()), 404);
        }
    }

    @ParameterizedTest
    @CsvSource({
            "MISSING_LOCATOR, false", "MISSING_LOCATOR, true",
            "CHANGED_LOCATOR_TARGET, false", "CHANGED_LOCATOR_TARGET, true",
            "REPLACED_OCCURRENCE, false", "REPLACED_OCCURRENCE, true",
            "CHANGED_DEADLINE, false", "CHANGED_DEADLINE, true"
    })
    void rejectsDisplacedSourceBeforeTheBatchWithoutAcceptingAnotherCommand(SourceDisplacement sourceDisplacement, boolean previouslyAccepted) throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveReplayApplication application = new LiveReplayApplication(RETENTION, this.clock(), bean -> bean instanceof ReplayCommandRepository repository ? Mockito.spy(repository) : bean, replayTestStore.option());
                AdminClient adminClient = KafkaTestRecords.adminClient()
        ) {
            DeadLetterOccurrence source = ReplayTestStore.persist(application, event(UUID.randomUUID().toString()), DEAD_LETTERED_AT, writerSchemaId);
            this.now.set(BEFORE_DEADLINE);
            UUID acceptedCommandId = previouslyAccepted ? this.acceptedCommand(application.post(source.occurrenceId()), source.deliveryKey().eventId().toString()) : null;
            ReplayCommandRepository repository = application.get(ReplayCommandRepository.class);
            Mockito.doAnswer(invocation -> {
                        displaceSource(application.rows(), source, sourceDisplacement);
                        return invocation.callRealMethod();
                    })
                    .when(repository)
                    .admit(Mockito.eq(source), Mockito.any(UUID.class), Mockito.eq(1));
            ReplayTestStore.ensureSourceTopic(adminClient);
            Map<TopicPartition, Long> sourceOffsets = KafkaTestRecords.endOffsets(adminClient, "webhook-events");

            this.assertProblem(application.post(source.occurrenceId()), 404);

            if (previouslyAccepted) {
                Assertions.assertThat(pendingCommand(application, source.occurrenceId()).getUuid("replay_command_id")).isEqualTo(acceptedCommandId);
                Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, "webhook-events")).isEqualTo(sourceOffsets);
            } else {
                Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), source.occurrenceId())).isEmpty();
                assertNoPublication(application, adminClient, sourceOffsets);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"pending_state = null", "datum_bytes = null", "writer_schema_id = 0", "delivery_attempt_count = 3"})
    void cannotConfirmConflictFromAnIncompleteAcceptanceMarker(String invalidAssignment) throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); LiveReplayApplication application = this.start(replayTestStore)) {
            WebhookEvent input = event(UUID.randomUUID().toString());
            DeadLetterOccurrence source = ReplayTestStore.persist(application, input, DEAD_LETTERED_AT, writerSchemaId);
            UUID occurrenceId = source.occurrenceId();
            this.now.set(BEFORE_DEADLINE);
            UUID commandId = this.acceptedCommand(application.post(occurrenceId), input.getEventId());
            CassandraTestRows cassandraTestRows = application.rows();
            cassandraTestRows.query(
                    "UPDATE " + cassandraTestRows.table("dead_letter_occurrence") + " SET " + invalidAssignment + " WHERE bucket = ? AND row_kind = 2 AND row_id = ? AND replay_count = -1" + CassandraTestRows.LOCATOR_KEYS,
                    DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId),
                    occurrenceId
            );

            this.assertProblem(application.post(occurrenceId), 503);

            Assertions.assertThat(ReplayTestStore.commandRows(cassandraTestRows, occurrenceId)).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("replay_command_id")).isEqualTo(commandId);
                Assertions.assertThat(row.isNull("published_at")).isTrue();
            });
            this.now.set(DEADLINE);
            this.assertProblem(application.post(occurrenceId), 404);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rechecksTheDeadlineBetweenLookupAndConditionalAdmission(boolean previouslyAccepted) throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); LiveReplayApplication application = this.start(replayTestStore)) {
            WebhookEvent webhookEvent = event(UUID.randomUUID().toString());
            DeadLetterOccurrence source = ReplayTestStore.persist(application, webhookEvent, DEAD_LETTERED_AT, writerSchemaId);
            if (previouslyAccepted) {
                this.now.set(BEFORE_DEADLINE);
                this.acceptedCommand(application.post(source.occurrenceId()), webhookEvent.getEventId());
            }
            Mockito.when(this.clock.instant()).thenReturn(BEFORE_DEADLINE, DEADLINE);

            this.assertProblem(application.post(source.occurrenceId()), 404);

            Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), source.occurrenceId())).hasSize(previouslyAccepted ? 1 : 0);
        }
    }

    @ParameterizedTest
    @EnumSource(ConditionalReply.class)
    void distinguishesLateAndLostRepliesFromUnappliedAndAmbiguousWrites(ConditionalReply conditionalReply) throws Exception {
        AtomicReference<ConditionalReply> nextReply = new AtomicReference<>();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveReplayApplication application = new LiveReplayApplication(RETENTION, this.clock(), this.respondToBatch(nextReply), replayTestStore.option());
                AdminClient adminClient = KafkaTestRecords.adminClient()
        ) {
            WebhookEvent input = event(UUID.randomUUID().toString());
            DeadLetterOccurrence source = ReplayTestStore.persist(application, input, DEAD_LETTERED_AT, writerSchemaId);
            ReplayTestStore.ensureSourceTopic(adminClient);
            Map<TopicPartition, Long> sourceOffsets = KafkaTestRecords.endOffsets(adminClient, "webhook-events");
            nextReply.set(conditionalReply);
            this.now.set(BEFORE_DEADLINE);

            MockHttpServletResponse response = application.post(source.occurrenceId());

            if (Objects.equals(conditionalReply, ConditionalReply.FAILED_BEFORE_APPLY)) {
                this.assertProblem(response, 503);
                Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), source.occurrenceId())).isEmpty();
                assertNoPublication(application, adminClient, sourceOffsets);
                return;
            }
            Row command = pendingCommand(application, source.occurrenceId());
            UUID commandId = command.getUuid("replay_command_id");
            assertCommand(command, source, commandId, writerSchemaId, WebhookEnvelopeFixtures.writeDatum(input));
            DeadLetterOccurrence newer = ReplayTestStore.persist(application, WebhookEvent.newBuilder(input).setReplayCount(1).build(), DEAD_LETTERED_AT.plusMillis(1), writerSchemaId);
            if (Objects.equals(conditionalReply, ConditionalReply.LATE_APPLIED)) {
                Assertions.assertThat(this.now.get()).isEqualTo(DEADLINE);
                Assertions.assertThat(this.acceptedCommand(response, input.getEventId())).isEqualTo(commandId);
            } else {
                this.assertProblem(response, 503);
                this.assertProblem(application.post(source.occurrenceId()), 409);
            }
            this.now.set(DEADLINE);
            this.assertProblem(application.post(source.occurrenceId()), 404);
            Assertions.assertThat(application.get(DeadLetterOccurrenceRepository.class).findLatestByDeliveryKey(source.deliveryKey())).contains(newer);
            Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), newer.occurrenceId())).isEmpty();
            if (Objects.equals(conditionalReply, ConditionalReply.LOST_APPLIED)) {
                try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(sourceOffsets)) {
                    application.get(ReplayRelayService.class).relayPending();
                    ConsumerRecord<String, Object> record = KafkaTestRecords.awaitRecord(kafkaConsumer, input.getEventId());
                    WebhookEvent replayEvent = (WebhookEvent) record.value();
                    Assertions.assertThat(record.key()).isEqualTo(input.getEndpointId());
                    Assertions.assertThat(replayEvent.getReplayCommandId()).isEqualTo(commandId.toString());
                    Assertions.assertThat(replayEvent.getReplayCount()).isEqualTo(1);
                }
            }
        }
    }

    @Test
    void retriesTheExactOccurrenceAfterLosingTheHttpResponseEvenWhenANewerOccurrenceExists() throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); LiveReplayApplication application = this.start(replayTestStore)) {
            WebhookEvent input = event(UUID.randomUUID().toString());
            DeadLetterOccurrence source = ReplayTestStore.persist(application, input, DEAD_LETTERED_AT, writerSchemaId);
            this.now.set(BEFORE_DEADLINE);

            application.post(source.occurrenceId()); // Discard the HTTP reply without inspecting its status or body.

            UUID commandId = pendingCommand(application, source.occurrenceId()).getUuid("replay_command_id");
            Assertions.assertThat(commandId).isNotNull();
            WebhookEvent successor = WebhookEvent.newBuilder(input).setReplayCount(1).setGenerationStartAttemptCount(4).setDeliveryAttemptCount(8).build();
            DeadLetterOccurrence newer = ReplayTestStore.persist(application, successor, DEAD_LETTERED_AT.plusMillis(1), writerSchemaId);
            this.assertProblem(application.post(source.occurrenceId()), 409);
            this.now.set(DEADLINE);
            this.assertProblem(application.post(source.occurrenceId()), 404);
            Assertions.assertThat(application.get(DeadLetterOccurrenceRepository.class).findLatestByDeliveryKey(source.deliveryKey())).contains(newer);
            Assertions.assertThat(pendingCommand(application, source.occurrenceId()).getUuid("replay_command_id")).isEqualTo(commandId);
            Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), newer.occurrenceId())).isEmpty();
        }
    }

    @ParameterizedTest
    @CsvSource({"8, 1, 4, 202", "2147483643, 0, 0, 202", "2147483644, 0, 0, 503", "4, 2147483647, 4, 503", "-1, 0, 0, 503", "4, 0, 1, 503", "4, 1, 5, 503"})
    void validatesGenerationAndReservesFourMoreAttemptsEvenWithOnlyOneConfiguredAttempt(int attempts, int replayCount, int generationStart, int expectedStatus) throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveReplayApplication application = new LiveReplayApplication(RETENTION, this.clock(), bean -> bean, replayTestStore.option(), "--gregor.webhook.maximum-attempts=1")
        ) {
            WebhookEvent input = WebhookEvent.newBuilder(event(UUID.randomUUID().toString())).setDeliveryAttemptCount(attempts).setReplayCount(replayCount).setGenerationStartAttemptCount(generationStart).build();
            DeadLetterOccurrence source = ReplayTestStore.persist(application, input, DEAD_LETTERED_AT, writerSchemaId);
            this.now.set(BEFORE_DEADLINE);

            MockHttpServletResponse response = application.post(source.occurrenceId());

            if (expectedStatus == 202) {
                UUID commandId = this.acceptedCommand(response, input.getEventId());
                assertCommand(pendingCommand(application, source.occurrenceId()), source, commandId, writerSchemaId, WebhookEnvelopeFixtures.writeDatum(input));
            } else {
                this.assertProblem(response, expectedStatus);
                Mockito.when(this.clock.instant()).thenReturn(BEFORE_DEADLINE, DEADLINE);
                this.assertProblem(application.post(source.occurrenceId()), 404);
                Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), source.occurrenceId())).isEmpty();
            }
        }
    }

    private Clock clock() {
        Mockito.when(this.clock.instant()).thenAnswer(_ -> this.now.get());
        return this.clock;
    }

    private LiveReplayApplication start(ReplayTestStore replayTestStore) {
        return new LiveReplayApplication(RETENTION, this.clock(), bean -> bean, replayTestStore.option());
    }

    private UnaryOperator<Object> respondToBatch(AtomicReference<ConditionalReply> nextReply) {
        return bean -> {
            if (!(bean instanceof CqlSession cqlSession)) {
                return bean;
            }
            CqlSession observedSession = Mockito.spy(cqlSession);
            Mockito.doAnswer(invocation -> {
                        ConditionalReply conditionalReply = nextReply.getAndSet(null);
                        if (Objects.nonNull(conditionalReply)) {
                            BatchStatement batchStatement = invocation.getArgument(0);
                            Assertions.assertThat(batchStatement.getBatchType()).isEqualTo(DefaultBatchType.LOGGED);
                            Assertions.assertThat(batchStatement.size()).isEqualTo(3);
                            Assertions.assertThat(batchStatement.getConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_QUORUM);
                            Assertions.assertThat(batchStatement.getSerialConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_SERIAL);
                            Assertions.assertThat(batchStatement.isIdempotent()).isFalse();
                            Assertions.assertThat(batchStatement.isTracing()).isFalse();
                        }
                        if (Objects.equals(conditionalReply, ConditionalReply.FAILED_BEFORE_APPLY)) {
                            throw new IllegalStateException(PRIVATE_DRIVER_DETAIL);
                        }
                        ResultSet resultSet = (ResultSet) invocation.callRealMethod();
                        if (Objects.isNull(conditionalReply)) {
                            return resultSet;
                        }
                        return switch (conditionalReply) {
                            case LATE_APPLIED -> {
                                this.now.set(DEADLINE);
                                yield resultSet;
                            }
                            case MALFORMED_APPLIED -> {
                                ResultSet malformedResultSet = Mockito.mock(ResultSet.class);
                                Row row = resultSet.one();
                                Mockito.when(malformedResultSet.getColumnDefinitions()).thenReturn(resultSet.getColumnDefinitions());
                                Mockito.when(malformedResultSet.wasApplied()).thenReturn(true);
                                Mockito.when(malformedResultSet.one()).thenReturn(row, row, null);
                                Mockito.when(malformedResultSet.iterator()).thenAnswer(_ -> List.of(row, row).iterator());
                                Mockito.when(malformedResultSet.all()).thenReturn(List.of(row, row));
                                yield malformedResultSet;
                            }
                            case LOST_APPLIED, FAILED_BEFORE_APPLY -> throw new IllegalStateException(PRIVATE_DRIVER_DETAIL);
                        };
                    })
                    .when(observedSession)
                    .execute(Mockito.<Request>argThat(BatchStatement.class::isInstance), Mockito.any());
            return observedSession;
        };
    }

    private UUID acceptedCommand(MockHttpServletResponse response, String eventId) throws Exception {
        Assertions.assertThat(response.getStatus()).isEqualTo(202);
        JsonNode jsonNode = this.objectMapper.readTree(response.getContentAsString());
        Assertions.assertThat(jsonNode.size()).isEqualTo(2);
        Assertions.assertThat(jsonNode.get("eventId").asString()).isEqualTo(eventId);
        return UUID.fromString(jsonNode.get("replayCommandId").asString());
    }

    private void assertProblem(MockHttpServletResponse response, int status) throws Exception {
        Assertions.assertThat(response.getStatus()).isEqualTo(status);
        String body = response.getContentAsString();
        Assertions.assertThat(body).doesNotContain(PRIVATE_DRIVER_DETAIL, "replayCommandId", "writer_schema_id", "webhook-signature", "whsec_");
        JsonNode jsonNode = this.objectMapper.readTree(body);
        Assertions.assertThat(jsonNode.get("title").asString()).isEqualTo(switch (status) {
            case 404 -> "Occurrence not found";
            case 409 -> "Replay already accepted";
            case 503 -> "Replay admission unavailable";
            default -> throw new AssertionError("Unexpected status " + status);
        });
        Assertions.assertThat(jsonNode.get("detail").asString()).isEqualTo(switch (status) {
            case 404 -> "The dead-letter occurrence is unknown or expired.";
            case 409 -> "A replay was already accepted for this occurrence.";
            case 503 -> "Replay admission could not be confirmed.";
            default -> throw new AssertionError("Unexpected status " + status);
        });
    }

    private static UnaryOperator<Object> gateTwoAdmissions(CountDownLatch admissionsReady) {
        return bean -> {
            if (!(bean instanceof CqlSession cqlSession)) {
                return bean;
            }
            CqlSession observedSession = Mockito.spy(cqlSession);
            Mockito.doAnswer(invocation -> {
                        admissionsReady.countDown();
                        Assertions.assertThat(admissionsReady.await(10, TimeUnit.SECONDS)).as("both requests reached the conditional write").isTrue();
                        return invocation.callRealMethod();
                    })
                    .when(observedSession)
                    .execute(Mockito.<Request>argThat(request -> request instanceof BatchStatement batchStatement && batchStatement.size() == 3), Mockito.any());
            return observedSession;
        };
    }

    private static WebhookEvent event(String eventId) {
        return WebhookEvent.newBuilder(WebhookEnvelopeFixtures.currentEvent(eventId, 0, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT)).setEventType("replay.test").build();
    }

    private static Row pendingCommand(LiveReplayApplication application, UUID occurrenceId) {
        List<Row> rows = ReplayTestStore.commandRows(application.rows(), occurrenceId);
        Assertions.assertThat(rows).hasSize(1);
        Row row = rows.getFirst();
        Assertions.assertThat(row.getString("pending_state")).isEqualTo("pending");
        Assertions.assertThat(row.isNull("published_at")).isTrue();
        return row;
    }

    private static void assertCommand(Row row, DeadLetterOccurrence source, UUID commandId, int writerSchemaId, byte[] datumBytes) {
        Assertions.assertThat(commandId).isNotNull();
        Assertions.assertThat(row.getUuid("replay_command_id")).isEqualTo(commandId);
        Assertions.assertThat(row.getUuid("row_id")).isEqualTo(source.occurrenceId());
        Assertions.assertThat(row.getUuid("target_tenant_id")).isEqualTo(source.deliveryKey().tenantId());
        Assertions.assertThat(row.getUuid("target_event_id")).isEqualTo(source.deliveryKey().eventId());
        Assertions.assertThat(row.getUuid("target_endpoint_id")).isEqualTo(source.deliveryKey().endpointId());
        Assertions.assertThat(row.getInt("target_replay_count")).isEqualTo(source.replayCount());
        Assertions.assertThat(row.getInt("command_replay_count")).isEqualTo(source.replayCount() + 1);
        Assertions.assertThat(row.getInt("delivery_attempt_count")).isEqualTo(source.deliveryAttemptCount());
        Assertions.assertThat(row.getInt("writer_schema_id")).isEqualTo(writerSchemaId);
        Assertions.assertThat(row.getByteBuffer("datum_bytes")).isEqualTo(ByteBuffer.wrap(datumBytes));
    }

    private static void assertRetainedOccurrence(LiveReplayApplication application, DeadLetterOccurrence source) {
        DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = application.get(DeadLetterOccurrenceRepository.class);
        Assertions.assertThat(deadLetterOccurrenceRepository.findById(source.occurrenceId())).contains(source);
        Assertions.assertThat(deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(source.deliveryKey(), source.replayCount())).contains(source);
    }

    private static List<RetainedCell> retainedCells(LiveReplayApplication application, DeadLetterOccurrence source, int observedSecond) {
        String table = application.rows().table("dead_letter_occurrence");
        int bucket = source.deadLetterOccurrenceKey().bucket();
        DeliveryKey deliveryKey = source.deliveryKey();
        CqlSession cqlSession = application.get(CqlSession.class);
        Row canonical = cqlSession.execute(SimpleStatement.newInstance(
                "SELECT TTL(writer_schema_id) AS ttl, WRITETIME(writer_schema_id) AS written_at, TTL(replay_datum_size) AS size_ttl, WRITETIME(replay_datum_size) AS size_written_at FROM " + table
                        + " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND key_tenant_id = ? AND key_endpoint_id = ? AND replay_count = 0",
                bucket,
                deliveryKey.eventId(),
                deliveryKey.tenantId(),
                deliveryKey.endpointId()
        ).setNowInSeconds(observedSecond)).one();
        Row locator = cqlSession.execute(SimpleStatement.newInstance(
                "SELECT TTL(target_replay_count) AS ttl, WRITETIME(target_replay_count) AS written_at FROM " + table + " WHERE bucket = ? AND row_kind = 1 AND row_id = ?",
                bucket,
                source.occurrenceId()
        ).setNowInSeconds(observedSecond)).one();
        return List.of(
                new RetainedCell(canonical.getInt("ttl"), canonical.getLong("written_at")),
                new RetainedCell(canonical.getInt("size_ttl"), canonical.getLong("size_written_at")),
                new RetainedCell(locator.getInt("ttl"), locator.getLong("written_at"))
        );
    }

    private static void displaceSource(CassandraTestRows cassandraTestRows, DeadLetterOccurrence source, SourceDisplacement sourceDisplacement) {
        String table = cassandraTestRows.table("dead_letter_occurrence");
        int bucket = source.deadLetterOccurrenceKey().bucket();
        DeliveryKey deliveryKey = source.deliveryKey();
        String locatorAddress = " WHERE bucket = ? AND row_kind = 1 AND row_id = ? AND replay_count = -1" + CassandraTestRows.LOCATOR_KEYS;
        String canonicalAddress = " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND key_tenant_id = ? AND key_endpoint_id = ? AND replay_count = 0";
        switch (sourceDisplacement) {
            case MISSING_LOCATOR -> cassandraTestRows.query("DELETE FROM " + table + locatorAddress, bucket, source.occurrenceId());
            case CHANGED_LOCATOR_TARGET -> cassandraTestRows.query("UPDATE " + table + " USING TTL 60 SET target_endpoint_id = ?" + locatorAddress, UUID.randomUUID(), bucket, source.occurrenceId());
            case REPLACED_OCCURRENCE -> cassandraTestRows.query(
                    "UPDATE " + table + " USING TTL 60 SET occurrence_id = ?" + canonicalAddress,
                    UUID.randomUUID(),
                    bucket,
                    deliveryKey.eventId(),
                    deliveryKey.tenantId(),
                    deliveryKey.endpointId()
            );
            case CHANGED_DEADLINE -> cassandraTestRows.query(
                    "UPDATE " + table + " USING TTL 60 SET expires_nano = 123456790" + canonicalAddress,
                    bucket,
                    deliveryKey.eventId(),
                    deliveryKey.tenantId(),
                    deliveryKey.endpointId()
            );
        }
    }

    private static void assertNoPublication(LiveReplayApplication application, AdminClient adminClient, Map<TopicPartition, Long> sourceOffsets) throws Exception {
        application.get(ReplayRelayService.class).relayPending();
        Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, "webhook-events")).isEqualTo(sourceOffsets);
    }

    private enum ConditionalReply {
        LATE_APPLIED, MALFORMED_APPLIED, LOST_APPLIED, FAILED_BEFORE_APPLY
    }

    private enum SourceDisplacement {
        MISSING_LOCATOR, CHANGED_LOCATOR_TARGET, REPLACED_OCCURRENCE, CHANGED_DEADLINE
    }

    private record RetainedCell(int ttl, long writeTime) {}
}
