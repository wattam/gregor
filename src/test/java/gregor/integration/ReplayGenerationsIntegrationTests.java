package gregor.integration;

import com.sun.net.httpserver.HttpServer;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryOutcome;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.dto.DeliveryKey;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointHealthRepository;
import gregor.route.WebhookRoute;
import gregor.service.ReplayRelayService;
import org.apache.camel.CamelContext;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.camel.component.kafka.KafkaEndpoint;
import org.apache.camel.spi.RouteController;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

class ReplayGenerationsIntegrationTests {

    private static final String SOURCE_TOPIC = "webhook-events";
    private static final String AUDIT_TOPIC = "persist-delivery-attempt";
    private static final String DEAD_LETTER_TOPIC = "webhook-events-dead-letter";
    private static final List<String> RETRY_TOPICS = List.of("webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h");
    private static final Duration DEAD_LETTER_RETENTION = Duration.ofDays(30);
    private static final String SIGNING_SECRET = "whsec_MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=";
    private static final byte[] PAYLOAD_BYTES = {(byte) 0xfe, 0, 0x7b, 0x22, 0x67, 0x22, 0x7d};
    private static final int GENERATIONS = 3;

    @ParameterizedTest
    @CsvSource({"1,, false", "4,, false", "4, HEALTHY, false", "4, DEGRADED, false", "4, UNHEALTHY, false", "1,, true", "4,, true"})
    void auditsRepeatedExhaustionAndReplayRegardlessOfEndpointHealthAndCircuitBreaker(int maximumAttempts, @Nullable EndpointHealthState storedEndpointHealthState, boolean openBreaker) throws Exception {
        String eventId = UUID.randomUUID().toString();
        DeliveryKey deliveryKey = CassandraTestRows.deliveryKey(UUID.fromString(eventId));
        WebhookEvent sourceEvent = WebhookEvent
                .newBuilder(WebhookEnvelopeFixtures.currentEvent(eventId, 0, null))
                .setEventType("replay.generations.test")
                .setPayload(ByteBuffer.wrap(PAYLOAD_BYTES))
                .setRetryCount(0)
                .setDeliveryAttemptCount(0)
                .build();
        AtomicReference<Instant> currentInstantReference = new AtomicReference<>(Instant.now().truncatedTo(ChronoUnit.MILLIS));
        Clock clock = Mockito.mock(Clock.class);
        Mockito.when(clock.instant()).thenAnswer(_ -> currentInstantReference.get());
        BlockingQueue<ReceivedRequest> receivedRequests = new LinkedBlockingQueue<>();
        AtomicInteger responseStatus = new AtomicInteger(503);
        HttpServer httpServer = createReceiver(receivedRequests, responseStatus);
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); AdminClient adminClient = KafkaTestRecords.adminClient()) {
            try (
                    LiveReplayApplication application = new LiveReplayApplication(
                            "30d",
                            clock,
                            bean -> bean,
                            replayTestStore.option(),
                            "--spring.kafka.admin.auto-create=true",
                            "--gregor.webhook.maximum-attempts=" + maximumAttempts,
                            "--gregor.webhook.signing-secret=" + SIGNING_SECRET,
                            "--gregor.webhook.receiver-url=http://127.0.0.1:" + httpServer.getAddress().getPort()
                    )
            ) {
                EndpointHealthRepository endpointHealthRepository = application.get(EndpointHealthRepository.class);
                EndpointHealthKey endpointHealthKey = new EndpointHealthKey(deliveryKey.tenantId(), deliveryKey.endpointId());
                EndpointHealth seededEndpointHealth = Objects.isNull(storedEndpointHealthState) ? null : fixedHealth(endpointHealthKey, storedEndpointHealthState, currentInstantReference.get());
                if (Objects.nonNull(seededEndpointHealth)) {
                    Assertions.assertThat(endpointHealthRepository.insertIfAbsent(seededEndpointHealth)).isTrue();
                }
                EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = application.get(EndpointCircuitBreakerRepository.class);
                // An opening beyond the test clock keeps the breaker open. The breaker ignores every attempt under test.
                Instant openedAt = currentInstantReference.get().plus(Duration.ofDays(3));
                EndpointCircuitBreaker openEndpointCircuitBreaker = EndpointCircuitBreakerFixtures.open(endpointHealthKey, 1L, openedAt, openedAt.plusSeconds(60));
                if (openBreaker) {
                    Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(openEndpointCircuitBreaker)).isTrue();
                }
                Map<TopicPartition, Long> inputOffsets = KafkaTestRecords.endOffsets(adminClient, DeadLetterTestRecords.APPLICATION_TOPICS.toArray(String[]::new));
                String groupPrefix = "it-replay-generations-" + UUID.randomUUID() + "-";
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
                        KafkaConsumer<String, Object> auditConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, AUDIT_TOPIC));
                        KafkaConsumer<String, Object> retryConsumer = KafkaTestRecords.consumer(KafkaTestRecords.retryEndOffsets(adminClient));
                        KafkaConsumer<String, Object> deadLetterConsumer = KafkaTestRecords.consumer(forTopic(inputOffsets, DEAD_LETTER_TOPIC));
                        KafkaProducer<String, Object> kafkaProducer = KafkaTestRecords.confluentProducer()
                ) {
                    DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = application.get(DeadLetterOccurrenceRepository.class);
                    GenerationRun generationRun = new GenerationRun(
                            routeController,
                            deadLetterOccurrenceRepository,
                            adminClient,
                            groupPrefix,
                            currentInstantReference,
                            deliveryKey,
                            maximumAttempts,
                            auditConsumer,
                            retryConsumer,
                            deadLetterConsumer
                    );
                    kafkaProducer.send(new ProducerRecord<>(SOURCE_TOPIC, sourceEvent.getEndpointId(), sourceEvent)).get(10, TimeUnit.SECONDS);
                    List<DeadLetterOccurrence> deadLetterOccurrences = new ArrayList<>();
                    List<UUID> replayCommandIds = new ArrayList<>();
                    for (int replayCount = 0; replayCount < GENERATIONS; replayCount++) {
                        if (replayCount > 0) {
                            // Keep the replayed first attempt out of the previous generation's last timestamp second.
                            currentInstantReference.updateAndGet(instant -> instant.plusSeconds(1));
                            MockHttpServletResponse response = application.post(deadLetterOccurrences.getLast().occurrenceId());
                            Assertions.assertThat(response.getStatus()).isEqualTo(202);
                            JsonNode responseJsonNode = new ObjectMapper().readTree(response.getContentAsString());
                            Assertions.assertThat(responseJsonNode.get("eventId").asString()).isEqualTo(eventId);
                            replayCommandIds.add(UUID.fromString(responseJsonNode.get("replayCommandId").asString()));
                            Assertions.assertThat(application.rows().attempts(deliveryKey, "replay_count, attempt_number")).hasSize(replayCount * maximumAttempts);
                            application.get(ReplayRelayService.class).relayPending();
                        }
                        ConsumerRecord<String, Object> generationStart = KafkaTestRecords.awaitRecord(sourceConsumer, eventId);
                        WebhookEvent generationStartEvent = (WebhookEvent) generationStart.value();
                        Assertions.assertThat(generationStartEvent.getReplayCount()).isEqualTo(replayCount);
                        Assertions.assertThat(generationStartEvent.getDeliveryAttemptCount()).isEqualTo(replayCount * maximumAttempts);
                        Assertions.assertThat(generationStartEvent.getReplayCommandId()).isEqualTo(replayCount == 0 ? null : replayCommandIds.getLast().toString());
                        deadLetterOccurrences.add(exhaustGeneration(generationRun, replayCount, generationStart));
                    }

                    Assertions.assertThat(replayCommandIds).hasSize(2).doesNotHaveDuplicates();
                    Assertions.assertThat(application.rows().attempts(deliveryKey, "replay_count, attempt_number, generation_start_attempt_count, dead_lettered, outcome, http_status"))
                            .containsExactlyElementsOf(
                                    IntStream
                                            .range(0, GENERATIONS * maximumAttempts)
                                            .mapToObj(attemptIndex -> Map.<String, Object>of(
                                                    "replay_count", attemptIndex / maximumAttempts,
                                                    "attempt_number", attemptIndex + 1,
                                                    "generation_start_attempt_count", attemptIndex / maximumAttempts * maximumAttempts,
                                                    "dead_lettered", (attemptIndex + 1) % maximumAttempts == 0,
                                                    "outcome", "RETRYABLE_FAILURE",
                                                    "http_status", 503
                                            ))
                                            .toList()
                            );

                    Assertions.assertThat(deadLetterOccurrences).extracting(DeadLetterOccurrence::occurrenceId).doesNotContainNull().doesNotHaveDuplicates();
                    Assertions.assertThat(deadLetterOccurrences).extracting(DeadLetterOccurrence::replayCount).containsExactly(0, 1, 2);
                    Assertions.assertThat(deadLetterOccurrences).extracting(DeadLetterOccurrence::deliveryAttemptCount).containsExactly(maximumAttempts, maximumAttempts * 2, maximumAttempts * 3);
                    for (int replayCount = 0; replayCount < GENERATIONS; replayCount++) {
                        Assertions.assertThat(deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(deliveryKey, replayCount)).contains(deadLetterOccurrences.get(replayCount));
                    }
                    for (DeadLetterOccurrence replayedOccurrence : deadLetterOccurrences.subList(0, 2)) {
                        Assertions.assertThat(deadLetterOccurrenceRepository.findById(replayedOccurrence.occurrenceId())).contains(replayedOccurrence);
                    }

                    Map<TopicPartition, Long> sourceOffsets = KafkaTestRecords.endOffsets(adminClient, SOURCE_TOPIC);
                    for (DeadLetterOccurrence replayedOccurrence : deadLetterOccurrences.subList(0, 2)) {
                        Assertions.assertThat(application.post(replayedOccurrence.occurrenceId()).getStatus()).as("repeated replay of generation %d", replayedOccurrence.replayCount()).isEqualTo(409);
                    }
                    application.get(ReplayRelayService.class).relayPending();
                    Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, SOURCE_TOPIC)).isEqualTo(sourceOffsets);

                    responseStatus.set(204);
                    currentInstantReference.updateAndGet(instant -> instant.plusSeconds(1));
                    assertSuccessfulReplay(application, generationRun, sourceConsumer, deadLetterOccurrences.getLast());

                    if (openBreaker) {
                        Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).contains(openEndpointCircuitBreaker);
                    }
                    EndpointHealth endpointHealth = endpointHealthRepository.findByKey(endpointHealthKey).orElseThrow();
                    if (Objects.nonNull(seededEndpointHealth)) {
                        Assertions.assertThat(endpointHealth).isEqualTo(seededEndpointHealth);
                    } else {
                        Assertions.assertThat(endpointHealth.revision()).isEqualTo((long) GENERATIONS * maximumAttempts + 1L);
                        Assertions.assertThat(endpointHealth.state()).isEqualTo(EndpointHealthState.DEGRADED);
                        Assertions.assertThat(endpointHealth.consecutiveFailures()).isZero();
                        Assertions.assertThat(endpointHealth.consecutiveSuccesses()).isEqualTo(1);
                        Assertions.assertThat(endpointHealth.signals())
                                .extracting(EndpointHealthSignal::replayCount, EndpointHealthSignal::attemptNumber)
                                .containsExactlyElementsOf(IntStream.rangeClosed(0, GENERATIONS * maximumAttempts).mapToObj(attemptIndex -> Assertions.tuple(attemptIndex / maximumAttempts, attemptIndex + 1)).toList());
                    }
                }
            }
        } finally {
            httpServer.stop(0);
        }

        List<ReceivedRequest> eventRequests = receivedRequests.stream().filter(receivedRequest -> Objects.equals(receivedRequest.webhookId(), eventId)).toList();
        Assertions.assertThat(eventRequests).hasSize(GENERATIONS * maximumAttempts + 1);
        Assertions.assertThat(eventRequests).extracting(ReceivedRequest::webhookTimestamp).doesNotContainNull().doesNotHaveDuplicates();
        for (ReceivedRequest eventRequest : eventRequests) {
            Assertions.assertThat(eventRequest.payloadBytes()).containsExactly(PAYLOAD_BYTES);
            Assertions.assertThat(eventRequest.webhookSignature()).isEqualTo(WebhookSignatureFixtures.expectedSignature(SIGNING_SECRET, eventId, eventRequest.webhookTimestamp(), PAYLOAD_BYTES));
        }
    }

    // Signals dated beyond the test clock keep the state fixed. The projection drops every attempt under test.
    private static EndpointHealth fixedHealth(EndpointHealthKey endpointHealthKey, EndpointHealthState endpointHealthState, Instant now) {
        String outcomes = switch (endpointHealthState) {
            case HEALTHY -> "S";
            case DEGRADED -> "F";
            case UNHEALTHY -> "FFFFF";
        };
        List<EndpointHealthSignal> endpointHealthSignals = EndpointHealthFixtures.signals(outcomes, now.plus(Duration.ofDays(3)));
        boolean healthy = Objects.equals(endpointHealthState, EndpointHealthState.HEALTHY);
        return EndpointHealthFixtures.health(endpointHealthKey, 1L, endpointHealthState, endpointHealthSignals.getLast().attemptedAt(), healthy ? 0 : outcomes.length(), healthy ? 1 : 0, endpointHealthSignals);
    }

    private static void assertSuccessfulReplay(LiveReplayApplication application, GenerationRun generationRun, KafkaConsumer<String, Object> sourceConsumer, DeadLetterOccurrence deadLetterOccurrence) throws Exception {
        DeliveryKey deliveryKey = generationRun.deliveryKey();
        String eventId = deliveryKey.eventId().toString();
        int previousAttempts = GENERATIONS * generationRun.maximumAttempts();
        Map<TopicPartition, Long> retryOffsets = KafkaTestRecords.retryEndOffsets(generationRun.adminClient());
        Map<TopicPartition, Long> deadLetterOffsets = KafkaTestRecords.endOffsets(generationRun.adminClient(), DEAD_LETTER_TOPIC);
        Assertions.assertThat(application.post(deadLetterOccurrence.occurrenceId()).getStatus()).isEqualTo(202);
        application.get(ReplayRelayService.class).relayPending();

        ConsumerRecord<String, Object> replay = KafkaTestRecords.awaitRecord(sourceConsumer, eventId);
        WebhookEvent replayEvent = (WebhookEvent) replay.value();
        Assertions.assertThat(replayEvent.getReplayCount()).isEqualTo(GENERATIONS);
        Assertions.assertThat(replayEvent.getDeliveryAttemptCount()).isEqualTo(previousAttempts);
        ConsumerRecord<String, Object> audit = KafkaTestRecords.awaitRecord(generationRun.auditConsumer(), eventId);
        DeliveryAttempt deliveryAttempt = (DeliveryAttempt) audit.value();
        Assertions.assertThat(deliveryAttempt.getReplayCount()).isEqualTo(GENERATIONS);
        Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(previousAttempts + 1);
        Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(DeliveryOutcome.SUCCEEDED);
        Assertions.assertThat(deliveryAttempt.getHttpStatus()).isEqualTo(204);
        Assertions.assertThat(deliveryAttempt.getDeadLettered()).isFalse();
        awaitCommit(generationRun, audit);
        awaitCommit(generationRun, replay);
        Assertions.assertThat(application.rows().attempts(deliveryKey, "replay_count, attempt_number, outcome, http_status, dead_lettered"))
                .hasSize(previousAttempts + 1)
                .last()
                .isEqualTo(Map.of("replay_count", GENERATIONS, "attempt_number", previousAttempts + 1, "outcome", "SUCCEEDED", "http_status", 204, "dead_lettered", false));
        Assertions.assertThat(KafkaTestRecords.retryEndOffsets(generationRun.adminClient())).isEqualTo(retryOffsets);
        Assertions.assertThat(KafkaTestRecords.endOffsets(generationRun.adminClient(), DEAD_LETTER_TOPIC)).isEqualTo(deadLetterOffsets);
        Assertions.assertThat(generationRun.deadLetterOccurrenceRepository().findByDeliveryKeyAndReplayCount(deliveryKey, GENERATIONS)).isEmpty();
    }

    private static DeadLetterOccurrence exhaustGeneration(GenerationRun generationRun, int replayCount, ConsumerRecord<String, Object> generationStart) throws Exception {
        RouteController routeController = generationRun.routeController();
        String eventId = generationRun.deliveryKey().eventId().toString();
        ConsumerRecord<String, Object> delivery = generationStart;
        List<String> startedRetryRoutes = new ArrayList<>();
        for (int retryCount = 0; retryCount < generationRun.maximumAttempts(); retryCount++) {
            ConsumerRecord<String, Object> audit = KafkaTestRecords.awaitRecord(generationRun.auditConsumer(), eventId);
            awaitCommit(generationRun, audit);
            awaitCommit(generationRun, delivery);
            if (retryCount < generationRun.maximumAttempts() - 1) {
                ConsumerRecord<String, Object> retry = KafkaTestRecords.awaitRecord(generationRun.retryConsumer(), eventId);
                Assertions.assertThat(retry.topic()).isEqualTo(RETRY_TOPICS.get(retryCount));
                generationRun.currentInstantReference().set(((WebhookEvent) retry.value()).getNextEligibleAt());
                String retryRoute = KafkaTestRecords.consumerRoute(retry.topic());
                routeController.startRoute(retryRoute);
                startedRetryRoutes.add(retryRoute);
                delivery = retry;
            }
        }
        ConsumerRecord<String, Object> deadLetter = KafkaTestRecords.awaitRecord(generationRun.deadLetterConsumer(), eventId);
        awaitCommit(generationRun, deadLetter);
        // A running retry consumer would wait in real time for the next generation's successor, so each generation restarts them after advancing the clock.
        for (String retryRoute : startedRetryRoutes) {
            KafkaTestRecords.stopRetryConsumer(routeController, retryRoute);
        }

        DeadLetterOccurrence deadLetterOccurrence = generationRun.deadLetterOccurrenceRepository().findByDeliveryKeyAndReplayCount(generationRun.deliveryKey(), replayCount).orElseThrow();
        Instant deadLetteredAt = Instant.ofEpochMilli(deadLetter.timestamp());
        Assertions.assertThat(deadLetterOccurrence.deliveryAttemptCount()).isEqualTo((replayCount + 1) * generationRun.maximumAttempts());
        Assertions.assertThat(deadLetterOccurrence.deadLetteredAt()).isEqualTo(deadLetteredAt);
        Assertions.assertThat(deadLetterOccurrence.expiresAt()).isEqualTo(deadLetteredAt.plus(DEAD_LETTER_RETENTION));
        Assertions.assertThat(deadLetterOccurrence.storedWebhookEnvelope().datumBytes()).containsExactly(WebhookEnvelopeFixtures.writeDatum((WebhookEvent) deadLetter.value()));
        return deadLetterOccurrence;
    }

    private static void isolateConsumerGroups(LiveReplayApplication application, String groupPrefix, Map<TopicPartition, Long> offsets) {
        CamelContext camelContext = application.get(CamelContext.class);
        Set<String> initializedGroupIds = ConcurrentHashMap.newKeySet();
        DefaultKafkaClientFactory fixtureFactory = new DefaultKafkaClientFactory() {
            @Override
            @SuppressWarnings("unchecked")
            public Consumer<Object, Object> getConsumer(Properties properties) {
                String topic = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
                String groupId = groupPrefix + topic;
                properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
                Consumer<Object, Object> consumer = super.getConsumer(properties);
                // Seed each group once. A restarted retry consumer resumes from its committed offset.
                if (initializedGroupIds.add(groupId)) {
                    Map<TopicPartition, Long> topicOffsets = forTopic(offsets, topic);
                    consumer.assign(topicOffsets.keySet());
                    consumer.commitSync(topicOffsets.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> new OffsetAndMetadata(entry.getValue()))), Duration.ofSeconds(10));
                    consumer.unsubscribe();
                }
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

    private static void awaitCommit(GenerationRun generationRun, ConsumerRecord<String, Object> consumerRecord) throws Exception {
        String groupId = generationRun.groupPrefix() + consumerRecord.topic();
        TopicPartition topicPartition = new TopicPartition(consumerRecord.topic(), consumerRecord.partition());
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            if (KafkaTestRecords.committedOffset(generationRun.adminClient(), groupId, topicPartition) > consumerRecord.offset()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Replay generation record was not committed on " + topicPartition + " at " + consumerRecord.offset());
    }

    private static HttpServer createReceiver(BlockingQueue<ReceivedRequest> receivedRequests, AtomicInteger responseStatus) throws Exception {
        HttpServer httpServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        httpServer.createContext(
                "/", httpExchange -> {
                    try (httpExchange) {
                        receivedRequests.add(new ReceivedRequest(
                                httpExchange.getRequestHeaders().getFirst("webhook-id"),
                                httpExchange.getRequestHeaders().getFirst("webhook-timestamp"),
                                httpExchange.getRequestHeaders().getFirst("webhook-signature"),
                                httpExchange.getRequestBody().readAllBytes()
                        ));
                        httpExchange.sendResponseHeaders(responseStatus.get(), -1);
                    }
                }
        );
        httpServer.start();
        return httpServer;
    }

    private record GenerationRun(
            RouteController routeController,
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository,
            AdminClient adminClient,
            String groupPrefix,
            AtomicReference<Instant> currentInstantReference,
            DeliveryKey deliveryKey,
            int maximumAttempts,
            KafkaConsumer<String, Object> auditConsumer,
            KafkaConsumer<String, Object> retryConsumer,
            KafkaConsumer<String, Object> deadLetterConsumer
    ) {}

    private record ReceivedRequest(String webhookId, String webhookTimestamp, String webhookSignature, byte[] payloadBytes) {}
}
