package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.ConfluentWriterSchemaResolver;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.ReplayCommandRepository;
import gregor.service.ReplayRelayService;
import org.apache.camel.CamelContext;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.ObjectMapper;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;

@ExtendWith(OutputCaptureExtension.class)
class ReplayRelayIntegrationTests {

    private static final String TOPIC = "webhook-events";
    private static final String RELAY_ROUTE = "replay-command-relay";
    private static final String SIGNING_SECRET = "whsec_MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=";
    private static final String PRIVATE_PAYLOAD_DETAIL = "private replay payload detail";
    private static final byte[] PAYLOAD_BYTES = {(byte) 0xff, 0, 0x20, 0x0a};

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void acceptsDuringBrokerOutageAndPublishesAfterTheSourcePhysicallyExpiresAndGregorRestarts() throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        WebhookEvent sourceEvent = sourceEvent();
        Clock clock = Clock.systemUTC();
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); AdminClient adminClient = KafkaTestRecords.adminClient()) {
            ReplayTestStore.ensureSourceTopic(adminClient);
            Map<TopicPartition, Long> offsets = KafkaTestRecords.endOffsets(adminClient, TOPIC);
            UUID occurrenceId;
            UUID commandId;
            try (
                    LiveReplayApplication application = new LiveReplayApplication("5s", clock, bean -> bean, replayTestStore.option());
                    ServerSocket unavailableBroker = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                    ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor()
            ) {
                CompletableFuture<Void> producerInitialized = new CompletableFuture<>();
                CompletableFuture<Void> brokerFailure = new CompletableFuture<>();
                disconnectProducer(application, unavailableBroker, producerInitialized);
                application.get(ConfluentWriterSchemaResolver.class).resolve(writerSchemaId);
                application.rows().canonicalRows(UUID.fromString(sourceEvent.getEventId()));
                DeadLetterOccurrence source = ReplayTestStore.persist(application, sourceEvent, Instant.now().truncatedTo(ChronoUnit.MILLIS), writerSchemaId);
                occurrenceId = source.occurrenceId();

                commandId = this.acceptedCommand(application.post(occurrenceId), sourceEvent.getEventId());
                Assertions.assertThat(producerInitialized).isNotDone();
                executorService.submit(() -> {
                    try {
                        application.get(ReplayRelayService.class).relayPending();
                        brokerFailure.complete(null);
                    } catch (RuntimeException exception) {
                        brokerFailure.completeExceptionally(exception);
                    }
                });
                producerInitialized.get(10, TimeUnit.SECONDS);
                brokerFailure.get(15, TimeUnit.SECONDS);
                assertPending(application, occurrenceId, commandId, sourceEvent);
                Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, TOPIC)).isEqualTo(offsets);
                awaitCondition(() -> application.rows().canonicalRows(source.deliveryKey().eventId()).isEmpty() && application.rows().locatorRows(occurrenceId).isEmpty());
                assertPending(application, occurrenceId, commandId, sourceEvent);
                Assertions.assertThat(application.post(occurrenceId).getStatus()).isEqualTo(404);
            }

            try (LiveReplayApplication restartedApplication = new LiveReplayApplication("5s", clock, bean -> bean, replayTestStore.option()); KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(offsets)) {
                startRelay(restartedApplication);
                ConsumerRecord<String, Object> record = KafkaTestRecords.awaitRecord(kafkaConsumer, sourceEvent.getEventId());
                assertReplay(record, sourceEvent, commandId);
                assertPublished(restartedApplication, occurrenceId, commandId);
                Assertions.assertThat(restartedApplication.post(occurrenceId).getStatus()).isEqualTo(404);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"1048302, 1048440, 1048487, 202", "1048439, 1048577, 1048624, 202", "1049285, 1049424, 1049471, 202", "1049286, 1049425, 1049472, 503"})
    void publishesLargeReplaysWithinTheReservedKafkaBudgetOrRejectsWithoutWriting(int payloadSize, int datumSize, int reservedSize, int expectedStatus) throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        // The other fields occupy 135 bytes. The payload length takes three bytes below 1,048,576 and four above it.
        byte[] payloadBytes = new byte[payloadSize];
        payloadBytes[0] = (byte) 0xff;
        payloadBytes[payloadBytes.length - 1] = 0x20;
        WebhookEvent sourceEvent = WebhookEvent.newBuilder(sourceEvent()).setNextEligibleAt(null).setPayload(ByteBuffer.wrap(payloadBytes)).build();
        Assertions.assertThat(WebhookEnvelopeFixtures.writeDatum(sourceEvent)).hasSize(datumSize);
        Instant timestamp = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveReplayApplication application = new LiveReplayApplication("30d", Clock.systemUTC(), bean -> bean, replayTestStore.option());
                AdminClient adminClient = KafkaTestRecords.adminClient()
        ) {
            ReplayTestStore.ensureSourceTopic(adminClient);
            Map<TopicPartition, Long> offsets = KafkaTestRecords.endOffsets(adminClient, TOPIC);
            DeadLetterOccurrence source = ReplayTestStore.persist(application, sourceEvent, timestamp, writerSchemaId);
            Assertions.assertThat(source.replayDatumSize()).isEqualTo(reservedSize);
            MockHttpServletResponse response = application.post(source.occurrenceId());
            Assertions.assertThat(response.getStatus()).isEqualTo(expectedStatus);

            application.get(ReplayRelayService.class).relayPending();

            if (expectedStatus == 202) {
                UUID commandId = this.acceptedCommand(response, sourceEvent.getEventId());
                try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(offsets)) {
                    assertReplay(KafkaTestRecords.awaitRecord(kafkaConsumer, sourceEvent.getEventId()), sourceEvent, commandId);
                }
                assertPublished(application, source.occurrenceId(), commandId);
            } else {
                Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), source.occurrenceId())).isEmpty();
                Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, TOPIC)).isEqualTo(offsets);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(ConfirmationReply.class)
    void recoversFromUnconfirmedPublicationUsingTheDurableMarker(ConfirmationReply confirmationReply, CapturedOutput capturedOutput) throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        WebhookEvent sourceEvent = sourceEvent();
        Instant publishedAt = Instant.parse("2026-12-05T12:10:00Z");
        Clock clock = Clock.fixed(publishedAt, ZoneOffset.UTC);
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); AdminClient adminClient = KafkaTestRecords.adminClient()) {
            ReplayTestStore.ensureSourceTopic(adminClient);
            Map<TopicPartition, Long> offsets = KafkaTestRecords.endOffsets(adminClient, TOPIC);
            UUID occurrenceId;
            UUID commandId;
            ConsumerRecord<String, Object> first;
            AtomicReference<UUID> commandToFault = new AtomicReference<>();
            try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(offsets)) {
                try (
                        LiveReplayApplication application = new LiveReplayApplication(
                                "30d",
                                clock,
                                faultPublicationConfirmation(commandToFault, confirmationReply),
                                replayTestStore.option(),
                                "--gregor.webhook.signing-secret=" + SIGNING_SECRET
                        )
                ) {
                    DeadLetterOccurrence source = ReplayTestStore.persist(application, sourceEvent, publishedAt.minusSeconds(60), writerSchemaId);
                    occurrenceId = source.occurrenceId();
                    commandId = this.acceptedCommand(application.post(occurrenceId), sourceEvent.getEventId());
                    commandToFault.set(commandId);

                    application.get(ReplayRelayService.class).relayPending();

                    Assertions.assertThat(commandToFault.get()).isNull();
                    first = KafkaTestRecords.awaitRecord(kafkaConsumer, sourceEvent.getEventId());
                    assertReplay(first, sourceEvent, commandId);
                    if (Objects.equals(confirmationReply, ConfirmationReply.LOST_APPLIED)) {
                        assertPublished(application, occurrenceId, commandId);
                    } else {
                        assertPending(application, occurrenceId, commandId, sourceEvent);
                    }
                }

                Map<TopicPartition, Long> acknowledgedOffsets = new HashMap<>(offsets);
                acknowledgedOffsets.put(new TopicPartition(first.topic(), first.partition()), first.offset() + 1);
                Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, TOPIC)).isEqualTo(acknowledgedOffsets);
                try (LiveReplayApplication restartedApplication = new LiveReplayApplication("30d", clock, bean -> bean, replayTestStore.option())) {
                    if (Objects.equals(confirmationReply, ConfirmationReply.LOST_APPLIED)) {
                        restartedApplication.get(ReplayRelayService.class).relayPending();
                        Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, TOPIC)).isEqualTo(acknowledgedOffsets);
                    } else {
                        startRelay(restartedApplication);
                        ConsumerRecord<String, Object> resend = KafkaTestRecords.awaitRecord(kafkaConsumer, sourceEvent.getEventId());
                        assertReplay(resend, sourceEvent, commandId);
                        Assertions.assertThat(resend.partition()).isEqualTo(first.partition());
                        Assertions.assertThat(resend.offset()).isGreaterThan(first.offset());
                        Assertions.assertThat(resend.value()).isEqualTo(first.value());
                    }
                    assertPublished(restartedApplication, occurrenceId, commandId);
                    Assertions.assertThat(restartedApplication.post(occurrenceId).getStatus()).isEqualTo(409);
                    Row row = ReplayTestStore.commandRows(restartedApplication.rows(), occurrenceId).getFirst();
                    Assertions.assertThat(row.getInstant("published_at")).isEqualTo(publishedAt);
                }
            }
        }
        Assertions.assertThat(capturedOutput.getAll()).doesNotContain(PRIVATE_PAYLOAD_DETAIL, SIGNING_SECRET, "webhook-signature");
    }

    @Test
    void readsPendingCommandsAcrossTheCassandraPageBoundary() throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        Instant now = Instant.parse("2026-12-05T12:10:00Z");
        Clock clock = Clock.fixed(now, ZoneOffset.UTC);
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveReplayApplication application = new LiveReplayApplication("30d", clock, ReplayRelayIntegrationTests::observeSynchronousQueries, replayTestStore.option())
        ) {
            List<UUID> acceptedIds = new ArrayList<>();
            for (int index = 0; index < 33; index++) {
                WebhookEvent webhookEvent = sourceEvent();
                DeadLetterOccurrence source = ReplayTestStore.persist(application, webhookEvent, now.minusSeconds(60), writerSchemaId);
                acceptedIds.add(this.acceptedCommand(application.post(source.occurrenceId()), webhookEvent.getEventId()));
            }

            ReplayCommandRepository repository = application.get(ReplayCommandRepository.class);
            CqlSession observedSession = application.get(CqlSession.class);
            Mockito.clearInvocations(observedSession);
            List<UUID> pendingIds = new ArrayList<>();
            for (Row row : repository.pendingRows()) {
                pendingIds.add(repository.readPending(row).replayCommandId());
            }

            Assertions.assertThat(pendingIds).containsExactlyInAnyOrderElementsOf(acceptedIds);
            Mockito.verify(observedSession).execute(
                    Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && statement.getPageSize() == 32 && Objects.equals(statement.getConsistencyLevel(), DefaultConsistencyLevel.LOCAL_QUORUM)),
                    Mockito.any()
            );
        }
    }

    @Test
    void leavesMalformedPendingRowsUnpublished() throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        Instant now = Instant.parse("2026-12-05T12:10:00Z");
        Clock clock = Clock.fixed(now, ZoneOffset.UTC);
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                AdminClient adminClient = KafkaTestRecords.adminClient();
                LiveReplayApplication application = new LiveReplayApplication("30d", clock, bean -> bean, replayTestStore.option())
        ) {
            ReplayTestStore.ensureSourceTopic(adminClient);
            Map<TopicPartition, Long> offsets = KafkaTestRecords.endOffsets(adminClient, TOPIC);
            WebhookEvent webhookEvent = sourceEvent();
            DeadLetterOccurrence source = ReplayTestStore.persist(application, webhookEvent, now.minusSeconds(60), writerSchemaId);
            UUID occurrenceId = source.occurrenceId();
            UUID commandId = this.acceptedCommand(application.post(occurrenceId), webhookEvent.getEventId());
            CassandraTestRows cassandraTestRows = application.rows();
            Row original = ReplayTestStore.commandRows(cassandraTestRows, occurrenceId).getFirst();
            ReplayCommandRepository replayCommandRepository = application.get(ReplayCommandRepository.class);
            UUID foreignEventId = UUID.randomUUID();
            while (DeadLetterOccurrenceIds.bucketForEvent(foreignEventId) == DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId)) {
                foreignEventId = UUID.randomUUID();
            }
            List<PendingMutation> mutations = List.of(
                    new PendingMutation("target_tenant_id", null),
                    new PendingMutation("target_event_id", foreignEventId),
                    new PendingMutation("replay_command_id", null),
                    new PendingMutation("command_replay_count", 2),
                    new PendingMutation("delivery_attempt_count", -1),
                    new PendingMutation("writer_schema_id", 0)
            );
            for (PendingMutation mutation : mutations) {
                setCommandColumn(cassandraTestRows, occurrenceId, mutation.column(), mutation.value());
                Row malformedRow = replayCommandRepository.pendingRows().iterator().next();
                Assertions.assertThatThrownBy(() -> replayCommandRepository.readPending(malformedRow)).as(mutation.column()).isInstanceOf(RuntimeException.class).hasMessage("Invalid pending replay command").hasNoCause();

                application.get(ReplayRelayService.class).relayPending();

                Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, TOPIC)).isEqualTo(offsets);
                setCommandColumn(cassandraTestRows, occurrenceId, mutation.column(), original.getObject(mutation.column()));
                assertPending(application, occurrenceId, commandId, webhookEvent);
            }
        }
    }

    private static Object observeSynchronousQueries(Object bean) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        // Observe the initial execution. Let the real session fetch later pages internally.
        CqlSession observedSession = Mockito.mock(CqlSession.class, AdditionalAnswers.delegatesTo(cqlSession));
        Mockito.doCallRealMethod().when(observedSession).execute(Mockito.any(Statement.class));
        return observedSession;
    }

    private static void setCommandColumn(CassandraTestRows cassandraTestRows, UUID occurrenceId, String column, Object value) {
        cassandraTestRows.query(
                "UPDATE " + cassandraTestRows.table("dead_letter_occurrence") + " SET " + column + " = ? WHERE bucket = ? AND row_kind = 2 AND row_id = ? AND replay_count = -1" + CassandraTestRows.LOCATOR_KEYS,
                value,
                DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId),
                occurrenceId
        );
    }

    private static UnaryOperator<Object> faultPublicationConfirmation(AtomicReference<UUID> commandToFault, ConfirmationReply confirmationReply) {
        return bean -> {
            if (!(bean instanceof CqlSession cqlSession)) {
                return bean;
            }
            CqlSession observedSession = Mockito.spy(cqlSession);
            Mockito.doAnswer(invocation -> {
                        BoundStatement statement = invocation.getArgument(0);
                        commandToFault.set(null);
                        Assertions.assertThat(statement.getConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_QUORUM);
                        Assertions.assertThat(statement.getSerialConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_SERIAL);
                        Assertions.assertThat(statement.isTracing()).isFalse();
                        Assertions.assertThat(statement.isIdempotent()).isFalse();
                        return switch (confirmationReply) {
                            case FAILED_BEFORE_APPLY -> throw new IllegalStateException(PRIVATE_PAYLOAD_DETAIL, new IllegalStateException(SIGNING_SECRET));
                            case NOT_APPLIED -> {
                                ResultSet notApplied = observedSession.execute(statement.setUuid("command_id", UUID.randomUUID()));
                                Assertions.assertThat(notApplied.wasApplied()).isFalse();
                                yield notApplied;
                            }
                            case LOST_APPLIED -> {
                                ResultSet applied = (ResultSet) invocation.callRealMethod();
                                Assertions.assertThat(applied.wasApplied()).isTrue();
                                throw new IllegalStateException(PRIVATE_PAYLOAD_DETAIL, new IllegalStateException(SIGNING_SECRET));
                            }
                        };
                    })
                    .when(observedSession)
                    .execute(
                            Mockito.<Request>argThat(
                                    request -> Objects.nonNull(commandToFault.get())
                                            && request instanceof BoundStatement statement
                                            && statement.getPreparedStatement().getVariableDefinitions().firstIndexOf("command_id") >= 0
                                            && Objects.equals(commandToFault.get(), statement.getUuid("command_id"))
                            ),
                            Mockito.any()
                    );
            return observedSession;
        };
    }

    private static void disconnectProducer(LiveReplayApplication application, ServerSocket unavailableBroker, CompletableFuture<Void> initialized) {
        KafkaComponent kafkaComponent = application.get(CamelContext.class).getComponent("kafka", KafkaComponent.class);
        kafkaComponent.setKafkaClientFactory(new DefaultKafkaClientFactory() {
            @Override
            public Producer<Object, Object> getProducer(Properties properties) {
                properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:" + unavailableBroker.getLocalPort());
                properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "2000");
                initialized.complete(null);
                return new KafkaProducer<>(properties);
            }
        });
    }

    private UUID acceptedCommand(MockHttpServletResponse response, String eventId) throws Exception {
        Assertions.assertThat(response.getStatus()).isEqualTo(202);
        String body = response.getContentAsString();
        Assertions.assertThat(body).doesNotContain(SIGNING_SECRET, "webhook-signature", PRIVATE_PAYLOAD_DETAIL);
        Assertions.assertThat(this.objectMapper.readTree(body).get("eventId").asString()).isEqualTo(eventId);
        return UUID.fromString(this.objectMapper.readTree(body).get("replayCommandId").asString());
    }

    private static void startRelay(LiveReplayApplication application) throws Exception {
        application.get(CamelContext.class).getRouteController().startRoute(RELAY_ROUTE);
    }

    private static void assertPending(LiveReplayApplication application, UUID occurrenceId, UUID commandId, WebhookEvent sourceEvent) throws Exception {
        Row row = ReplayTestStore.commandRows(application.rows(), occurrenceId).getFirst();
        Assertions.assertThat(row.getUuid("replay_command_id")).isEqualTo(commandId);
        Assertions.assertThat(row.getString("pending_state")).isEqualTo("pending");
        Assertions.assertThat(row.isNull("published_at")).isTrue();
        Assertions.assertThat(row.getByteBuffer("datum_bytes")).isEqualTo(ByteBuffer.wrap(WebhookEnvelopeFixtures.writeDatum(sourceEvent)));
    }

    private static void assertPublished(LiveReplayApplication application, UUID occurrenceId, UUID commandId) throws InterruptedException {
        awaitCondition(() -> !ReplayTestStore.commandRows(application.rows(), occurrenceId).getFirst().isNull("published_at"));
        Row row = ReplayTestStore.commandRows(application.rows(), occurrenceId).getFirst();
        Assertions.assertThat(row.getUuid("replay_command_id")).isEqualTo(commandId);
        Assertions.assertThat(row.isNull("pending_state")).isTrue();
        Assertions.assertThat(row.isNull("datum_bytes")).isTrue();
        Assertions.assertThat(row.isNull("writer_schema_id")).isTrue();
    }

    private static void assertReplay(ConsumerRecord<String, Object> consumerRecord, WebhookEvent sourceEvent, UUID commandId) {
        Assertions.assertThat(consumerRecord.key()).isEqualTo(sourceEvent.getEndpointId());
        Assertions.assertThat(consumerRecord.headers()).isEmpty();
        WebhookEvent webhookEvent = (WebhookEvent) consumerRecord.value();
        Assertions.assertThat(webhookEvent.getEventId()).isEqualTo(sourceEvent.getEventId());
        Assertions.assertThat(webhookEvent.getTenantId()).isEqualTo(sourceEvent.getTenantId());
        Assertions.assertThat(webhookEvent.getEndpointId()).isEqualTo(sourceEvent.getEndpointId());
        Assertions.assertThat(webhookEvent.getEventType()).isEqualTo("replay.test");
        Assertions.assertThat(webhookEvent.getCreatedAt()).isEqualTo(WebhookEnvelopeFixtures.CREATED_AT);
        Assertions.assertThat(webhookEvent.getPayload()).isEqualTo(sourceEvent.getPayload());
        Assertions.assertThat(webhookEvent.getReplayCommandId()).isEqualTo(commandId.toString());
        Assertions.assertThat(webhookEvent.getReplayCount()).isEqualTo(1);
        Assertions.assertThat(webhookEvent.getGenerationStartAttemptCount()).isEqualTo(4);
        Assertions.assertThat(webhookEvent.getDeliveryAttemptCount()).isEqualTo(4);
        Assertions.assertThat(webhookEvent.getRetryCount()).isZero();
        Assertions.assertThat(webhookEvent.getNextEligibleAt()).isNull();
    }

    private static void awaitCondition(BooleanSupplier condition) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Replay state did not reach the expected condition before the deadline");
    }

    private enum ConfirmationReply {
        FAILED_BEFORE_APPLY, NOT_APPLIED, LOST_APPLIED
    }

    private record PendingMutation(String column, Object value) {}

    private static WebhookEvent sourceEvent() {
        return WebhookEvent.newBuilder(WebhookEnvelopeFixtures.currentEvent(UUID.randomUUID().toString(), 0, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT)).setEventType("replay.test").setPayload(ByteBuffer.wrap(PAYLOAD_BYTES)).build();
    }
}
