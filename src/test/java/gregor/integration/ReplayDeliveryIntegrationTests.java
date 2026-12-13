package gregor.integration;

import com.sun.net.httpserver.HttpServer;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.route.WebhookRoute;
import gregor.service.ReplayRelayService;
import org.apache.camel.CamelContext;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.builder.ExpressionBuilder;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.KafkaEndpoint;
import org.apache.camel.spi.RouteController;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

class ReplayDeliveryIntegrationTests {

    private static final String SOURCE_TOPIC = "webhook-events";
    private static final String AUDIT_TOPIC = "persist-delivery-attempt";
    private static final String DEAD_LETTER_TOPIC = "webhook-events-dead-letter";
    private static final List<String> RETRY_TOPICS = List.of("webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h");
    private static final List<Duration> SUCCESSOR_OFFSETS = List.of(Duration.ofMinutes(1), Duration.ofMinutes(11), Duration.ofMinutes(71));
    private static final String SIGNING_SECRET = "whsec_MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=";
    private static final byte[] PAYLOAD_BYTES = {(byte) 0xff, 0, 0x7b, 0x20, 0x7d};

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void deliversAFullFreshBudgetWithCumulativeAuditsAndRejectsAnExhaustedReplayOnTheSourceTopic(int maximumAttempts) throws Exception {
        String eventId = UUID.randomUUID().toString();
        Instant deliveryStart = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        List<Instant> eligibleTimes = SUCCESSOR_OFFSETS.stream().map(deliveryStart::plus).toList();
        WebhookEvent sourceEvent = WebhookEvent
                .newBuilder(WebhookEnvelopeFixtures.currentEvent(eventId, 0, deliveryStart))
                .setEventType("replay.delivery.test")
                .setDeliveryAttemptCount(maximumAttempts)
                .setRetryCount(maximumAttempts - 1)
                .setPayload(ByteBuffer.wrap(PAYLOAD_BYTES))
                .build();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        BlockingQueue<ReceivedRequest> receivedRequests = new LinkedBlockingQueue<>();
        HttpServer httpServer = createReceiver(receivedRequests);
        AtomicReference<Instant> now = new AtomicReference<>(deliveryStart);
        Clock clock = Mockito.mock(Clock.class);
        Mockito.when(clock.instant()).thenAnswer(_ -> now.get());
        String receiverUrlOption = "--gregor.webhook.receiver-url=http://127.0.0.1:" + httpServer.getAddress().getPort();
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); AdminClient adminClient = KafkaTestRecords.adminClient()) {
            DeadLetterOccurrence source;
            String commandId;
            Map<TopicPartition, Long> inputOffsets;
            try (
                    LiveReplayApplication admittingApplication = new LiveReplayApplication(
                            "30d",
                            clock,
                            bean -> bean,
                            replayTestStore.option(),
                            "--spring.kafka.admin.auto-create=true",
                            "--gregor.webhook.maximum-attempts=1",
                            "--gregor.webhook.signing-secret=" + SIGNING_SECRET,
                            receiverUrlOption
                    )
            ) {
                inputOffsets = KafkaTestRecords.endOffsets(adminClient, DeadLetterTestRecords.APPLICATION_TOPICS.toArray(String[]::new));
                source = ReplayTestStore.persist(admittingApplication, sourceEvent, deliveryStart.minusSeconds(600), writerSchemaId);
                MockHttpServletResponse response = admittingApplication.post(source.occurrenceId());
                Assertions.assertThat(response.getStatus()).isEqualTo(202);
                commandId = new ObjectMapper().readTree(response.getContentAsString()).get("replayCommandId").asString();
                Assertions.assertThat(receivedRequests).isEmpty();
                Assertions.assertThat(admittingApplication.rows().attempts(source.deliveryKey(), "attempt_number")).isEmpty();
                Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, SOURCE_TOPIC)).isEqualTo(forTopic(inputOffsets, SOURCE_TOPIC));
            }

            try (
                    LiveReplayApplication application = new LiveReplayApplication(
                            "30d",
                            clock,
                            bean -> bean,
                            replayTestStore.option(),
                            "--gregor.webhook.signing-secret=" + SIGNING_SECRET,
                            "--gregor.webhook.maximum-attempts=" + maximumAttempts,
                            receiverUrlOption
                    )
            ) {
                String groupPrefix = "it-replay-" + UUID.randomUUID() + "-";
                isolateConsumerGroups(application, groupPrefix, inputOffsets);
                RouteController routeController = application.get(CamelContext.class).getRouteController();
                for (String route : List.of(WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT, WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT, WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT)) {
                    routeController.startRoute(route);
                }
                for (String topic : List.of(SOURCE_TOPIC, AUDIT_TOPIC, DEAD_LETTER_TOPIC)) {
                    routeController.startRoute(KafkaTestRecords.consumerRoute(topic));
                }

                try (
                        KafkaConsumer<String, Object> sourceConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, SOURCE_TOPIC));
                        KafkaConsumer<String, Object> outputConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, AUDIT_TOPIC));
                        KafkaConsumer<String, Object> successorConsumer = KafkaTestRecords.consumer(KafkaTestRecords.endOffsets(adminClient, RETRY_TOPICS.toArray(String[]::new)));
                        KafkaConsumer<String, Object> deadLetterConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, DEAD_LETTER_TOPIC));
                        KafkaProducer<String, Object> kafkaProducer = KafkaTestRecords.confluentProducer()
                ) {
                    routeController.startRoute("replay-command-relay");
                    ConsumerRecord<String, Object> replay = KafkaTestRecords.awaitRecord(sourceConsumer, eventId);
                    assertEvent(replay, sourceEvent, commandId, maximumAttempts, maximumAttempts, 0, null);
                    ConsumerRecord<String, Object> delivery = replay;
                    for (int retryCount = 0; retryCount < maximumAttempts; retryCount++) {
                        int attemptNumber = maximumAttempts + retryCount + 1;
                        boolean deadLettered = retryCount == maximumAttempts - 1;
                        ReceivedRequest receivedRequest = receivedRequests.poll(15, TimeUnit.SECONDS);
                        Assertions.assertThat(receivedRequest).isNotNull();
                        Assertions.assertThat(receivedRequest.webhookId()).isEqualTo(eventId);
                        Assertions.assertThat(receivedRequest.payloadBytes()).containsExactly(PAYLOAD_BYTES);
                        Assertions.assertThat(receivedRequest.replayHeader()).isNull();
                        Assertions.assertThat(receivedRequest.webhookSignature()).isEqualTo(WebhookSignatureFixtures.expectedSignature(SIGNING_SECRET, eventId, receivedRequest.webhookTimestamp(), PAYLOAD_BYTES));
                        ConsumerRecord<String, Object> audit = KafkaTestRecords.awaitRecord(outputConsumer, eventId);
                        assertAudit(audit, sourceEvent, maximumAttempts, attemptNumber, retryCount, deadLettered);
                        awaitCommit(adminClient, groupPrefix, audit.topic(), audit.partition(), audit.offset());
                        awaitCommit(adminClient, groupPrefix, delivery.topic(), delivery.partition(), delivery.offset());
                        if (!deadLettered) {
                            ConsumerRecord<String, Object> retry = KafkaTestRecords.awaitRecord(successorConsumer, eventId);
                            String retryTopic = RETRY_TOPICS.get(retryCount);
                            Instant nextEligibleAt = eligibleTimes.get(retryCount);
                            Assertions.assertThat(retry.topic()).isEqualTo(retryTopic);
                            assertEvent(retry, sourceEvent, commandId, maximumAttempts, attemptNumber, retryCount + 1, nextEligibleAt);
                            now.set(nextEligibleAt);
                            routeController.startRoute(KafkaTestRecords.consumerRoute(retryTopic));
                            delivery = retry;
                        }
                    }

                    ConsumerRecord<String, Object> deadLetter = KafkaTestRecords.awaitRecord(deadLetterConsumer, eventId);
                    assertEvent(deadLetter, sourceEvent, commandId, maximumAttempts, maximumAttempts * 2, maximumAttempts - 1, maximumAttempts == 1 ? null : eligibleTimes.getLast());
                    awaitCommit(adminClient, groupPrefix, deadLetter.topic(), deadLetter.partition(), deadLetter.offset());
                    DeadLetterOccurrence replayOccurrence = application.get(DeadLetterOccurrenceRepository.class).findByDeliveryKeyAndReplayCount(source.deliveryKey(), 1).orElseThrow();
                    Assertions.assertThat(replayOccurrence.occurrenceId()).isNotEqualTo(source.occurrenceId());
                    Assertions.assertThat(replayOccurrence.deliveryAttemptCount()).isEqualTo(maximumAttempts * 2);
                    Assertions.assertThat(replayOccurrence.storedWebhookEnvelope().datumBytes()).containsExactly(WebhookEnvelopeFixtures.writeDatum((WebhookEvent) deadLetter.value()));

                    Map<TopicPartition, Long> outputOffsets = KafkaTestRecords.endOffsets(adminClient, AUDIT_TOPIC, DEAD_LETTER_TOPIC);
                    Map<TopicPartition, Long> retryOffsets = KafkaTestRecords.retryEndOffsets(adminClient);
                    RecordMetadata exhausted = kafkaProducer.send(new ProducerRecord<>(SOURCE_TOPIC, sourceEvent.getEndpointId(), deadLetter.value())).get(10, TimeUnit.SECONDS);
                    awaitCommit(adminClient, groupPrefix, exhausted.topic(), exhausted.partition(), exhausted.offset());
                    Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, AUDIT_TOPIC, DEAD_LETTER_TOPIC)).isEqualTo(outputOffsets);
                    Assertions.assertThat(KafkaTestRecords.retryEndOffsets(adminClient)).isEqualTo(retryOffsets);
                    if (maximumAttempts == 1) {
                        Assertions.assertThat(retryOffsets).isEqualTo(inputOffsets.entrySet().stream().filter(entry -> RETRY_TOPICS.contains(entry.getKey().topic())).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)));
                    }
                    Assertions.assertThat(receivedRequests).isEmpty();
                    Assertions.assertThat(application.rows().attempts(source.deliveryKey(), "attempt_number, replay_count, generation_start_attempt_count, details"))
                            .containsExactlyElementsOf(
                                    IntStream
                                            .rangeClosed(maximumAttempts + 1, maximumAttempts * 2)
                                            .mapToObj(number -> Map.of("attempt_number", number, "replay_count", 1, "generation_start_attempt_count", maximumAttempts, "details", Map.of("type", "HTTP_FAILURE")))
                                            .toList()
                            );
                }
            }
        } finally {
            httpServer.stop(0);
        }
    }

    @Test
    void budgetsForTheTransportFailureAuditBeforeAdmittingALongEventType() throws Exception {
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        Instant deliveryStart = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        String topicPrefix = "it-replay-size-" + UUID.randomUUID();
        String sourceTopic = topicPrefix + "-source";
        String auditTopic = topicPrefix + "-attempt";
        String retryTopic = topicPrefix + "-retry";
        List<String> topics = List.of(sourceTopic, auditTopic, retryTopic);
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); AdminClient adminClient = KafkaTestRecords.adminClient()) {
            adminClient.createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(10, TimeUnit.SECONDS);
            try (LiveReplayApplication application = new LiveReplayApplication("30d", Clock.fixed(deliveryStart, ZoneOffset.UTC), ReplayDeliveryIntegrationTests::failTransport, replayTestStore.option())) {
                verifyLongEventTypes(application, adminClient, writerSchemaId, deliveryStart, sourceTopic, auditTopic, retryTopic);
            } finally {
                adminClient.deleteTopics(topics).all().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void verifyLongEventTypes(LiveReplayApplication application, AdminClient adminClient, int writerSchemaId, Instant deliveryStart, String sourceTopic, String auditTopic, String retryTopic) throws Exception {
        configureLongEventRoutes(application.get(CamelContext.class), sourceTopic, auditTopic, retryTopic);
        Map<TopicPartition, Long> inputOffsets = KafkaTestRecords.endOffsets(adminClient, sourceTopic, auditTopic, retryTopic);
        WebhookEvent rejectedEvent = longTypeEvent(1_049_155);
        DeadLetterOccurrence rejectedSource = ReplayTestStore.persist(application, rejectedEvent, deliveryStart, writerSchemaId);
        Assertions.assertThat(rejectedSource.replayDatumSize()).isEqualTo(1_049_472);
        Assertions.assertThat(application.post(rejectedSource.occurrenceId()).getStatus()).isEqualTo(503);
        Assertions.assertThat(ReplayTestStore.commandRows(application.rows(), rejectedSource.occurrenceId())).isEmpty();
        application.get(ReplayRelayService.class).relayPending();
        Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, sourceTopic, auditTopic, retryTopic)).isEqualTo(inputOffsets);

        WebhookEvent sourceEvent = longTypeEvent(1_049_154);
        DeadLetterOccurrence source = ReplayTestStore.persist(application, sourceEvent, deliveryStart, writerSchemaId);
        Assertions.assertThat(source.replayDatumSize()).isEqualTo(1_049_471);
        Assertions.assertThat(application.post(source.occurrenceId()).getStatus()).isEqualTo(202);

        try (
                KafkaConsumer<String, Object> sourceConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, sourceTopic));
                KafkaConsumer<String, Object> auditConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, auditTopic));
                KafkaConsumer<String, Object> retryConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, retryTopic))
        ) {
            application.get(ReplayRelayService.class).relayPending();
            ConsumerRecord<String, Object> replay = KafkaTestRecords.awaitRecord(sourceConsumer, sourceEvent.getEventId());
            DeliveryAttempt attempt = (DeliveryAttempt) KafkaTestRecords.awaitRecord(auditConsumer, sourceEvent.getEventId()).value();
            WebhookEvent retry = (WebhookEvent) KafkaTestRecords.awaitRecord(retryConsumer, sourceEvent.getEventId()).value();
            KafkaTestRecords.awaitCommit(adminClient, replay);

            Assertions.assertThat(attempt.getEventType()).isEqualTo(sourceEvent.getEventType());
            Assertions.assertThat(attempt.getAttemptNumber()).isEqualTo(5);
            Assertions.assertThat(attempt.getOutcome()).isEqualTo(gregor.avro.DeliveryOutcome.RETRYABLE_FAILURE);
            Assertions.assertThat(attempt.getHttpStatus()).isNull();
            Assertions.assertThat(attempt.getDetails()).isEqualTo(new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "IOException"));
            Assertions.assertThat(retry.getEventType()).isEqualTo(sourceEvent.getEventType());
            Assertions.assertThat(retry.getPayload()).isEqualTo(ByteBuffer.wrap(new byte[]{0x20}));
            Assertions.assertThat(retry.getRetryCount()).isEqualTo(1);
        }
    }

    private static void configureLongEventRoutes(CamelContext camelContext, String sourceTopic, String auditTopic, String retryTopic) throws Exception {
        // Keep the near-limit source and its retries out of other fixtures' delivery groups.
        String sourceRouteId = KafkaTestRecords.consumerRoute(SOURCE_TOPIC);
        AdviceWith.adviceWith(camelContext, sourceRouteId, routeBuilder -> routeBuilder.replaceFromWith(KafkaTestRecords.consumerRoute(sourceTopic)));
        AdviceWith.adviceWith(
                camelContext,
                WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT,
                routeBuilder -> {
                    routeBuilder.weaveByToUri("kafka:" + AUDIT_TOPIC).replace().to("kafka:" + auditTopic);
                    routeBuilder.weaveByToUri("kafka:" + RETRY_TOPICS.getFirst()).before().setHeader(KafkaConstants.OVERRIDE_TOPIC, ExpressionBuilder.constantExpression(retryTopic));
                }
        );
        camelContext.getEndpoint("kafka:" + SOURCE_TOPIC, KafkaEndpoint.class).getConfiguration().setTopic(sourceTopic);
        RouteController routeController = camelContext.getRouteController();
        routeController.startRoute(WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT);
        routeController.startRoute(WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT);
        routeController.startRoute(sourceRouteId);
    }

    private static Object failTransport(Object bean) {
        if (bean instanceof RestClient restClient) {
            return restClient.mutate().requestInterceptor((_, _, _) -> {
                throw new IOException("fixture transport failure");
            }).build();
        }
        return bean;
    }

    private static WebhookEvent longTypeEvent(int eventTypeLength) {
        return WebhookEvent
                .newBuilder(WebhookEnvelopeFixtures.currentEvent(UUID.randomUUID().toString(), 0, null))
                .setEventType("x".repeat(eventTypeLength))
                .setPayload(ByteBuffer.wrap(new byte[]{0x20}))
                .build();
    }

    private static void isolateConsumerGroups(LiveReplayApplication application, String groupPrefix, Map<TopicPartition, Long> offsets) {
        CamelContext camelContext = application.get(CamelContext.class);
        DefaultKafkaClientFactory fixtureFactory = new DefaultKafkaClientFactory() {
            @Override
            @SuppressWarnings("unchecked")
            public Consumer<Object, Object> getConsumer(Properties properties) {
                String topic = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
                properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupPrefix + topic);
                Consumer<Object, Object> consumer = super.getConsumer(properties);
                Map<TopicPartition, Long> topicOffsets = forTopic(offsets, topic);
                consumer.assign(topicOffsets.keySet());
                consumer.commitSync(topicOffsets.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> new OffsetAndMetadata(entry.getValue()))), Duration.ofSeconds(10));
                consumer.unsubscribe();
                return consumer;
            }
        };
        camelContext.getComponent("kafka", KafkaComponent.class).setKafkaClientFactory(fixtureFactory);
        for (String topic : DeadLetterTestRecords.APPLICATION_TOPICS) {
            KafkaEndpoint kafkaEndpoint = (KafkaEndpoint) camelContext.getRoute(KafkaTestRecords.consumerRoute(topic)).getEndpoint();
            kafkaEndpoint.setKafkaClientFactory(fixtureFactory);
        }
    }

    private static Map<TopicPartition, Long> forTopic(Map<TopicPartition, Long> offsets, String topic) {
        return offsets.entrySet().stream().filter(entry -> Objects.equals(entry.getKey().topic(), topic)).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private static void awaitCommit(AdminClient adminClient, String groupPrefix, String topic, int partition, long offset) throws Exception {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            if (KafkaTestRecords.committedOffset(adminClient, groupPrefix + topic, new TopicPartition(topic, partition)) > offset) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Replay fixture was not committed on " + topic + " at " + offset);
    }

    private static void assertEvent(ConsumerRecord<String, Object> record, WebhookEvent source, String commandId, int generationStart, int attempts, int retries, Instant nextEligibleAt) {
        Assertions.assertThat(record.key()).isEqualTo(source.getEndpointId());
        Assertions.assertThat(record.headers()).isEmpty();
        WebhookEvent event = (WebhookEvent) record.value();
        Assertions.assertThat(event.getEventId()).isEqualTo(source.getEventId());
        Assertions.assertThat(event.getTenantId()).isEqualTo(source.getTenantId());
        Assertions.assertThat(event.getEndpointId()).isEqualTo(source.getEndpointId());
        Assertions.assertThat(event.getEventType()).isEqualTo("replay.delivery.test");
        Assertions.assertThat(event.getCreatedAt()).isEqualTo(WebhookEnvelopeFixtures.CREATED_AT);
        Assertions.assertThat(event.getPayload()).isEqualTo(ByteBuffer.wrap(PAYLOAD_BYTES));
        Assertions.assertThat(event.getReplayCommandId()).isEqualTo(commandId);
        Assertions.assertThat(event.getReplayCount()).isEqualTo(1);
        Assertions.assertThat(event.getRetryCount()).isEqualTo(retries);
        Assertions.assertThat(event.getDeliveryAttemptCount()).isEqualTo(attempts);
        Assertions.assertThat(event.getGenerationStartAttemptCount()).isEqualTo(generationStart);
        Assertions.assertThat(event.getNextEligibleAt()).isEqualTo(nextEligibleAt);
    }

    private static void assertAudit(ConsumerRecord<String, Object> record, WebhookEvent source, int generationStart, int attemptNumber, int retryCount, boolean deadLettered) {
        Assertions.assertThat(record.key()).isEqualTo(source.getEndpointId());
        Assertions.assertThat(record.headers()).isEmpty();
        DeliveryAttempt deliveryAttempt = (DeliveryAttempt) record.value();
        Assertions.assertThat(deliveryAttempt.getEventId()).isEqualTo(source.getEventId());
        Assertions.assertThat(deliveryAttempt.getTenantId()).isEqualTo(source.getTenantId());
        Assertions.assertThat(deliveryAttempt.getEndpointId()).isEqualTo(source.getEndpointId());
        Assertions.assertThat(deliveryAttempt.getGenerationStartAttemptCount()).isEqualTo(generationStart);
        Assertions.assertThat(deliveryAttempt.getReplayCount()).isEqualTo(1);
        Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(attemptNumber);
        Assertions.assertThat(deliveryAttempt.getRetryCount()).isEqualTo(retryCount);
        Assertions.assertThat(deliveryAttempt.getHttpStatus()).isEqualTo(503);
        Assertions.assertThat(deliveryAttempt.getDetails()).isEqualTo(new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null));
        Assertions.assertThat(deliveryAttempt.getDeadLettered()).isEqualTo(deadLettered);
    }

    private static HttpServer createReceiver(BlockingQueue<ReceivedRequest> receivedRequests) throws Exception {
        HttpServer httpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        httpServer.createContext(
                "/", httpExchange -> {
                    try (httpExchange) {
                        receivedRequests.add(new ReceivedRequest(
                                httpExchange.getRequestHeaders().getFirst("webhook-id"),
                                httpExchange.getRequestHeaders().getFirst("webhook-timestamp"),
                                httpExchange.getRequestHeaders().getFirst("webhook-signature"),
                                httpExchange.getRequestHeaders().getFirst("replay-command-id"),
                                httpExchange.getRequestBody().readAllBytes()
                        ));
                        httpExchange.sendResponseHeaders(503, -1);
                    }
                }
        );
        httpServer.start();
        return httpServer;
    }

    private record ReceivedRequest(String webhookId, String webhookTimestamp, String webhookSignature, String replayHeader, byte[] payloadBytes) {}
}
