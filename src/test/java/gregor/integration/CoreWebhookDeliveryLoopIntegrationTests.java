package gregor.integration;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryOutcome;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.dto.DeliveryKey;
import gregor.entity.DeadLetterOccurrence;
import gregor.exception.InvalidWebhookEnvelopeException;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.route.WebhookRoute;
import gregor.service.DeadLetterOccurrenceService;
import gregor.service.WebhookService;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.avro.generic.GenericRecord;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.Route;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.KafkaEndpoint;
import org.apache.camel.spi.RouteController;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

@Import(CassandraTestRows.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ContextConfiguration(initializers = KafkaFixtureBrokerInitializer.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"gregor.webhook.maximum-attempts=4", "gregor.kafka.source-concurrency=2", "gregor.webhook.circuit-breaker.failure-threshold=100"})
class CoreWebhookDeliveryLoopIntegrationTests {

    private static final String TENANT_ID = "00000000-0000-0000-0000-000000000001";
    private static final String INGEST_ENDPOINT_ID = UUID.randomUUID().toString();
    private static final String SIGNING_SECRET = "whsec_" + Base64.getEncoder().encodeToString("01234567890123456789012345678901".getBytes(StandardCharsets.UTF_8));
    private static final TestReceiver TEST_RECEIVER = TestReceiver.start();
    private static final String KAFKA_CLIENT_ID = "gregor-it-core-" + UUID.randomUUID();
    private static final String RETRY_TOPIC = "webhook-events-retry-1m";

    // JUnit creates one instance per test invocation, so no breaker state is shared.
    private final UUID endpointId = UUID.randomUUID();

    @LocalServerPort
    private int serverPort;
    @Autowired
    private CamelContext camelContext;
    @Autowired
    @Qualifier("deadLetterKafkaClientFactory")
    private KafkaClientFactory deadLetterKafkaClientFactory;
    @Autowired
    @Qualifier("deliveryAttemptKafkaClientFactory")
    private KafkaClientFactory deliveryAttemptKafkaClientFactory;
    @Autowired
    private ProducerTemplate producerTemplate;
    @Autowired
    private CassandraTestRows cassandraTestRows;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private WebhookEnvelopeCodec webhookEnvelopeCodec;
    @Autowired
    private ConfluentAvroValueReader confluentAvroValueReader;
    @Autowired
    private DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;
    @MockitoSpyBean
    private WebhookService webhookService;
    @MockitoSpyBean
    private DeadLetterOccurrenceService deadLetterOccurrenceService;
    @MockitoSpyBean
    private Clock clock;

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry dynamicPropertyRegistry) {
        dynamicPropertyRegistry.add("camel.component.kafka.client-id", () -> KAFKA_CLIENT_ID);
        // Interrupt the pending wait before the first tier's real delay can elapse during shutdown.
        dynamicPropertyRegistry.add("camel.component.kafka.shutdown-timeout", () -> "1000");

        dynamicPropertyRegistry.add("gregor.webhook.tenant-id", () -> TENANT_ID);
        dynamicPropertyRegistry.add("gregor.webhook.endpoint-id", () -> INGEST_ENDPOINT_ID);
        dynamicPropertyRegistry.add("gregor.webhook.receiver-url", TEST_RECEIVER::uri);
        dynamicPropertyRegistry.add("gregor.webhook.signing-secret", () -> SIGNING_SECRET);
        dynamicPropertyRegistry.add("gregor.webhook.response-timeout", () -> "5s");
    }

    // The controlled clock never reaches the eligibility of some leftover events.
    @BeforeAll
    static void skipBacklog() throws Exception {
        KafkaTestRecords.skipBacklog();
    }

    @BeforeEach
    void resetReceiver() {
        TEST_RECEIVER.reset();
    }

    @AfterAll
    static void stopReceiver() {
        TEST_RECEIVER.close();
    }

    @Test
    void acceptsAndDeliversAnEndpointKeyedSpecificAvroEventThenPersistsItsAttempt() throws Exception {
        Instant eventTime = Instant.ofEpochSecond(1_700_000_000L);
        Mockito.when(this.clock.instant()).thenReturn(eventTime);

        try (
                AdminClient adminClient = KafkaTestRecords.adminClient();
                KafkaConsumer<String, Object> eventKafkaConsumer = this.observeNewRecords(adminClient, WebhookRoute.WEBHOOK_EVENT_TOPIC);
                KafkaConsumer<String, Object> attemptKafkaConsumer = this.observeNewRecords(adminClient, WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC)
        ) {
            HttpResponse<String> httpResponse = this.postEvent("{\"eventType\":\"order.created\",\"payload\":{\"orderId\":\"123\",\"name\":\"é\"}}");

            Assertions.assertThat(httpResponse.statusCode()).isEqualTo(202);
            String eventId = this.objectMapper.readTree(httpResponse.body()).get("eventId").asString();
            Assertions.assertThatCode(() -> UUID.fromString(eventId)).doesNotThrowAnyException();

            ConsumerRecord<String, Object> eventConsumerRecord = KafkaTestRecords.awaitRecord(eventKafkaConsumer, eventId);
            Assertions.assertThat(eventConsumerRecord.key()).isEqualTo(INGEST_ENDPOINT_ID);
            Assertions.assertThat(eventConsumerRecord.value()).isInstanceOf(WebhookEvent.class);
            WebhookEvent webhookEvent = (WebhookEvent) eventConsumerRecord.value();
            Assertions.assertThat(webhookEvent.getEventId()).isEqualTo(eventId);
            Assertions.assertThat(webhookEvent.getEventType()).isEqualTo("order.created");
            Assertions.assertThat(webhookEvent.getTenantId()).isEqualTo(TENANT_ID);
            Assertions.assertThat(webhookEvent.getEndpointId()).isEqualTo(INGEST_ENDPOINT_ID);
            Assertions.assertThat(webhookEvent.getCreatedAt()).isEqualTo(eventTime);
            Assertions.assertThat(webhookEvent.getRetryCount()).isZero();
            Assertions.assertThat(webhookEvent.getNextEligibleAt()).isNull();
            Assertions.assertThat(webhookEvent.getDeliveryAttemptCount()).isZero();
            Assertions.assertThat(webhookEvent.getReplayCount()).isZero();
            Assertions.assertThat(bytes(webhookEvent.getPayload())).isEqualTo("{\"orderId\":\"123\",\"name\":\"é\"}".getBytes(StandardCharsets.UTF_8));

            CapturedRequest initialCapturedRequest = TEST_RECEIVER.awaitRequest(eventId, 1);
            Assertions.assertThat(initialCapturedRequest.webhookId()).isEqualTo(eventId);
            Assertions.assertThat(initialCapturedRequest.bodyBytes()).isEqualTo("{\"orderId\":\"123\",\"name\":\"é\"}".getBytes(StandardCharsets.UTF_8));
            Assertions.assertThat(initialCapturedRequest.eventType()).isEqualTo("order.created");
            Assertions.assertThat(initialCapturedRequest.timestamp()).isEqualTo("1700000000");
            Assertions.assertThat(initialCapturedRequest.contentType()).startsWith("application/json");
            Assertions.assertThat(initialCapturedRequest.signature())
                    .isEqualTo(WebhookSignatureFixtures.expectedSignature(SIGNING_SECRET, eventId, initialCapturedRequest.timestamp(), "{\"orderId\":\"123\",\"name\":\"é\"}".getBytes(StandardCharsets.UTF_8)));

            ConsumerRecord<String, Object> attemptConsumerRecord = KafkaTestRecords.awaitRecord(attemptKafkaConsumer, eventId);
            Assertions.assertThat(attemptConsumerRecord.key()).isEqualTo(INGEST_ENDPOINT_ID);
            Assertions.assertThat(attemptConsumerRecord.value()).isInstanceOf(DeliveryAttempt.class);
            DeliveryAttempt deliveryAttempt = (DeliveryAttempt) attemptConsumerRecord.value();
            Assertions.assertThatCode(() -> UUID.fromString(deliveryAttempt.getAttemptId())).doesNotThrowAnyException();
            Assertions.assertThat(deliveryAttempt.getEventId()).isEqualTo(eventId);
            Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(1);
            Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(DeliveryOutcome.SUCCEEDED);
            Assertions.assertThat(deliveryAttempt.getHttpStatus()).isEqualTo(204);
            Assertions.assertThat(deliveryAttempt.getDetails()).isNull();
            Assertions.assertThat(deliveryAttempt.getLatencyMs()).isNotNegative();
            Assertions.assertThat(deliveryAttempt.getAttemptedAt()).isEqualTo(eventTime);
            Assertions.assertThat(deliveryAttempt.getRetryCount()).isZero();
            Assertions.assertThat(deliveryAttempt.getReplayCount()).isZero();
            Assertions.assertThat(deliveryAttempt.getDeadLettered()).isFalse();

            this.cassandraTestRows.awaitAttempts(ingestDeliveryKey(eventId), 1, "attempt_number");
            Map<String, Object> attemptColumns = this.cassandraTestRows.attempts(ingestDeliveryKey(eventId), "*").getFirst();
            Assertions.assertThat(attemptColumns.get("tenant_id").toString()).isEqualTo(TENANT_ID);
            Assertions.assertThat(attemptColumns.get("endpoint_id").toString()).isEqualTo(INGEST_ENDPOINT_ID);
            Assertions.assertThat(attemptColumns).containsEntry("event_type", "order.created").containsEntry("attempt_number", 1).containsEntry("outcome", "SUCCEEDED").containsEntry("http_status", 204);
            Assertions.assertThat((Long) attemptColumns.get("latency_ms")).isNotNegative();
            assertInitialAuditFields(attemptColumns);
            Assertions.assertThat(attemptColumns.get("details")).isEqualTo(Map.of());
            Assertions.assertThat(attemptColumns.get("event_id")).isEqualTo(UUID.fromString(eventId));
            Assertions.assertThat(attemptColumns.get("attempt_id")).isEqualTo(UUID.fromString(deliveryAttempt.getAttemptId()));
            Assertions.assertThat(attemptColumns.get("attempted_at")).isEqualTo(eventTime);
            Assertions.assertThat(this.deadLetterOccurrenceRepository.findLatestByDeliveryKey(ingestDeliveryKey(eventId))).isEmpty();
        }
    }

    @Test
    void deliversRepeatedIngestRequestsAsDistinctEvents() throws Exception {
        String body = "{\"eventType\":\"payload.test\",\"payload\":true}";
        HttpResponse<String> initialHttpResponse = this.postEvent(body);
        HttpResponse<String> repeatedHttpResponse = this.postEvent(body);

        Assertions.assertThat(initialHttpResponse.statusCode()).isEqualTo(202);
        Assertions.assertThat(repeatedHttpResponse.statusCode()).isEqualTo(202);
        String initialEventId = this.objectMapper.readTree(initialHttpResponse.body()).get("eventId").asString();
        String repeatedEventId = this.objectMapper.readTree(repeatedHttpResponse.body()).get("eventId").asString();
        Assertions.assertThat(initialEventId).isNotEqualTo(repeatedEventId);
        for (String eventId : List.of(initialEventId, repeatedEventId)) {
            TEST_RECEIVER.awaitRequest(eventId, 1);
            this.cassandraTestRows.awaitAttempts(ingestDeliveryKey(eventId), 1, "attempt_number");
        }
    }

    @Test
    void rejectsAnInvalidIngestRequestWithoutPublishingAnEvent() throws Exception {
        String topic = WebhookRoute.WEBHOOK_EVENT_TOPIC;
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            Map<TopicPartition, Long> offsetsBefore = KafkaTestRecords.endOffsets(adminClient, topic);
            HttpResponse<String> httpResponse = this.postEvent("{\"eventType\":\"order.created\",\"payload\":null}");

            Assertions.assertThat(httpResponse.statusCode()).isEqualTo(400);
            Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, topic)).isEqualTo(offsetsBefore);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {204, 400})
    void deliversALaterSourceEventBeforeThePendingRetryAndResumesTheRetryAfterRestart(int retryHttpStatus) throws Exception {
        Instant initial = Instant.parse("2026-07-25T12:00:00.123Z");
        Instant due = Instant.parse("2026-07-25T12:01:00.123Z");
        AtomicReference<Instant> currentInstantReference = new AtomicReference<>(initial);
        Mockito.doAnswer(_ -> currentInstantReference.get()).when(this.clock).instant();
        WebhookEvent firstWebhookEvent = this.event("delayed-first.test");
        WebhookEvent laterWebhookEvent = this.event("delayed-later.test");
        String eventId = firstWebhookEvent.getEventId();
        CountDownLatch eligibilityStartedCountDownLatch = new CountDownLatch(1);
        Mockito.doAnswer(invocationOnMock -> {
                    eligibilityStartedCountDownLatch.countDown();
                    return invocationOnMock.callRealMethod();
                })
                .when(this.webhookService)
                .awaitEligibility(Mockito.argThat(webhookRouteMessage -> Objects.equals(eventId, webhookRouteMessage.webhookEvent().getEventId())));
        String retryRoute = KafkaTestRecords.consumerRoute(RETRY_TOPIC);
        RouteController routeController = this.camelContext.getRouteController();
        String sourceTopic = WebhookRoute.WEBHOOK_EVENT_TOPIC;
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            Map<TopicPartition, Long> sourceOffsets = KafkaTestRecords.endOffsets(adminClient, sourceTopic);
            Map<TopicPartition, Long> retryOffsets = KafkaTestRecords.retryEndOffsets(adminClient);
            try (
                    AutoCloseable _ = () -> {
                        TEST_RECEIVER.clearRetryableFailure();
                        TEST_RECEIVER.respondWith(204);
                        try {
                            KafkaTestRecords.awaitPublishedCommits(adminClient, sourceTopic, sourceOffsets);
                        } finally {
                            KafkaTestRecords.drainRetries(adminClient, routeController, retryOffsets, currentInstantReference);
                            if (routeController.getRouteStatus(retryRoute).isStopped()) {
                                routeController.startRoute(retryRoute);
                            }
                        }
                    };
                    KafkaConsumer<String, Object> sourceKafkaConsumer = KafkaTestRecords.consumer(sourceOffsets);
                    KafkaConsumer<String, Object> retryKafkaConsumer = KafkaTestRecords.consumer(retryOffsets);
                    KafkaConsumer<String, Object> deadLetterKafkaConsumer = this.observeNewRecords(adminClient, "webhook-events-dead-letter")
            ) {
                TEST_RECEIVER.failOnly(eventId);
                this.sendToPartition(firstWebhookEvent, 0);
                KafkaTestRecords.awaitCommit(adminClient, KafkaTestRecords.awaitRecord(sourceKafkaConsumer, eventId));
                ConsumerRecord<String, Object> retryConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, eventId);
                Assertions.assertThat(retryConsumerRecord.topic()).isEqualTo(RETRY_TOPIC);
                WebhookEvent retryWebhookEvent = (WebhookEvent) retryConsumerRecord.value();
                Assertions.assertThat(retryConsumerRecord.key()).isEqualTo(firstWebhookEvent.getEndpointId());
                Assertions.assertThat(retryWebhookEvent.getNextEligibleAt()).isEqualTo(due);
                Assertions.assertThat(eligibilityStartedCountDownLatch.await(15, TimeUnit.SECONDS)).isTrue();

                this.sendToPartition(laterWebhookEvent, 0);
                KafkaTestRecords.awaitCommit(adminClient, KafkaTestRecords.awaitRecord(sourceKafkaConsumer, laterWebhookEvent.getEventId()));
                TEST_RECEIVER.awaitRequest(laterWebhookEvent.getEventId(), 1);
                this.awaitAttemptRows(laterWebhookEvent.getEventId(), 1);
                Assertions.assertThat(this.cassandraTestRows.attempts(this.deliveryKey(laterWebhookEvent.getEventId()), "outcome").getFirst().get("outcome")).isEqualTo("SUCCEEDED");
                Assertions.assertThat(currentInstantReference.get()).isBefore(due);
                Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(1);
                this.awaitAttemptRows(eventId, 1);

                KafkaTestRecords.stopRetryConsumer(routeController, retryRoute);
                Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(1);
                TEST_RECEIVER.clearRetryableFailure();
                TEST_RECEIVER.respondWith(retryHttpStatus);
                currentInstantReference.set(due);
                routeController.startRoute(retryRoute);
                CapturedRequest retriedCapturedRequest = TEST_RECEIVER.awaitRequest(eventId, 2);
                KafkaTestRecords.awaitCommit(adminClient, retryConsumerRecord);
                this.awaitAttemptRows(eventId, 2);
                Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(2);
                Assertions.assertThat(retriedCapturedRequest.webhookId()).isEqualTo(eventId);
                Assertions.assertThat(retriedCapturedRequest.timestamp()).isEqualTo(Long.toString(due.getEpochSecond()));
                Assertions.assertThat(retriedCapturedRequest.bodyBytes()).isEqualTo(bytes(firstWebhookEvent.getPayload()));
                boolean terminal = retryHttpStatus == 400;
                Assertions.assertThat(this.cassandraTestRows.attempts(this.deliveryKey(eventId), CassandraTestRows.AUDIT_RESULT_COLUMNS))
                        .containsExactly(
                                Map.of("attempt_number", 1, "retry_count", 0, "replay_count", 0, "outcome", "RETRYABLE_FAILURE", "http_status", 503, "dead_lettered", false),
                                Map.of("attempt_number", 2, "retry_count", 1, "replay_count", 0, "outcome", terminal ? "PERMANENT_FAILURE" : "SUCCEEDED", "http_status", retryHttpStatus, "dead_lettered", terminal)
                        );
                if (terminal) {
                    ConsumerRecord<String, Object> deadLetterConsumerRecord = KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, eventId);
                    Assertions.assertThat(deadLetterConsumerRecord.key()).isEqualTo(firstWebhookEvent.getEndpointId());
                    Assertions.assertThat(deadLetterConsumerRecord.value()).isEqualTo(WebhookEvent.newBuilder(retryWebhookEvent).setDeliveryAttemptCount(2).build());
                }
            }
        }
    }

    @Test
    void deadLettersRedirectsWithoutFollowingThem() throws Exception {
        TEST_RECEIVER.respondWith(302);
        try (
                AdminClient adminClient = KafkaTestRecords.adminClient();
                KafkaConsumer<String, Object> sourceKafkaConsumer = this.observeNewRecords(adminClient, WebhookRoute.WEBHOOK_EVENT_TOPIC);
                KafkaConsumer<String, Object> deadLetterKafkaConsumer = this.observeNewRecords(adminClient, "webhook-events-dead-letter")
        ) {
            HttpResponse<String> httpResponse = this.postEvent("{\"eventType\":\"redirect.test\",\"payload\":{}}");
            Assertions.assertThat(httpResponse.statusCode()).isEqualTo(202);
            String eventId = this.objectMapper.readTree(httpResponse.body()).get("eventId").asString();

            ConsumerRecord<String, Object> inputConsumerRecord = KafkaTestRecords.awaitRecord(sourceKafkaConsumer, eventId);
            KafkaTestRecords.awaitCommit(adminClient, inputConsumerRecord);
            ConsumerRecord<String, Object> deadLetterConsumerRecord = KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, eventId);
            Assertions.assertThat(deadLetterConsumerRecord.key()).isEqualTo(INGEST_ENDPOINT_ID);
            Assertions.assertThat(deadLetterConsumerRecord.value()).isEqualTo(WebhookEvent.newBuilder((WebhookEvent) inputConsumerRecord.value()).setDeliveryAttemptCount(1).build());
            this.cassandraTestRows.awaitAttempts(ingestDeliveryKey(eventId), 1, "attempt_number");
            Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(1);
            Assertions.assertThat(this.cassandraTestRows.attempts(ingestDeliveryKey(eventId), "outcome, http_status, dead_lettered").getFirst())
                    .containsEntry("outcome", "PERMANENT_FAILURE")
                    .containsEntry("http_status", 302)
                    .containsEntry("dead_lettered", true);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deadLettersTransportFailuresAndAuditsNullHttpStatusWhenNoHigherTierExists(boolean timeout) throws Exception {
        WebhookEvent webhookEvent = WebhookEvent.newBuilder(this.event("transport.test")).setCreatedAt(Instant.parse("2026-07-25T11:55:00Z")).setRetryCount(3).setDeliveryAttemptCount(2).setNextEligibleAt(Instant.EPOCH).build();
        WebhookEvent unrelatedWebhookEvent = WebhookEvent.newBuilder(webhookEvent).setEventId(UUID.randomUUID().toString()).build();
        String topic = "webhook-events-retry-1h";
        TEST_RECEIVER.failTransportOnly(webhookEvent.getEventId(), timeout);
        try (
                AdminClient adminClient = KafkaTestRecords.adminClient();
                KafkaConsumer<String, Object> inputKafkaConsumer = this.observeNewRecords(adminClient, topic);
                KafkaConsumer<String, Object> deadLetterKafkaConsumer = this.observeNewRecords(adminClient, "webhook-events-dead-letter")
        ) {
            for (WebhookEvent inputWebhookEvent : List.of(unrelatedWebhookEvent, webhookEvent)) {
                this.producerTemplate.sendBodyAndHeader("kafka:" + topic, inputWebhookEvent, KafkaConstants.KEY, inputWebhookEvent.getEndpointId());
                KafkaTestRecords.awaitCommit(adminClient, KafkaTestRecords.awaitRecord(inputKafkaConsumer, inputWebhookEvent.getEventId()));
            }
            ConsumerRecord<String, Object> deadLetterConsumerRecord = KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, webhookEvent.getEventId());
            Assertions.assertThat(deadLetterConsumerRecord.key()).isEqualTo(webhookEvent.getEndpointId());
            Assertions.assertThat(deadLetterConsumerRecord.value()).isEqualTo(WebhookEvent.newBuilder(webhookEvent).setDeliveryAttemptCount(3).build());
        } finally {
            TEST_RECEIVER.clearTransportFailure();
        }
        this.awaitAttemptRows(unrelatedWebhookEvent.getEventId(), 1);
        Assertions.assertThat(this.cassandraTestRows.attempts(this.deliveryKey(unrelatedWebhookEvent.getEventId()), "outcome").getFirst().get("outcome")).isEqualTo("SUCCEEDED");
        this.awaitAttemptRows(webhookEvent.getEventId(), 1);
        Assertions.assertThat(TEST_RECEIVER.count(webhookEvent.getEventId())).isEqualTo(1);
        Map<String, Object> attemptColumns = this.cassandraTestRows.attempts(this.deliveryKey(webhookEvent.getEventId()), "*").getFirst();
        Assertions.assertThat(attemptColumns)
                .containsEntry("attempt_number", 3)
                .containsEntry("outcome", "RETRYABLE_FAILURE")
                .containsEntry("http_status", null)
                .containsEntry("retry_count", 3)
                .containsEntry("replay_count", 0)
                .containsEntry("dead_lettered", true);
        Assertions.assertThat(attemptColumns.get("details")).isInstanceOfSatisfying(
                Map.class,
                details -> {
                    String failureType = (String) details.get("type");
                    Assertions.assertThat(failureType).isIn(timeout ? List.of("TIMEOUT") : List.of("CONNECTION_FAILURE", "INVALID_RESPONSE"));
                    Assertions.assertThat(details.get("exceptionClass")).isInstanceOf(String.class);
                    Map<String, String> messages = Map.of(
                            "TIMEOUT", "Webhook request timed out.",
                            "CONNECTION_FAILURE", "Webhook connection failed.",
                            "INVALID_RESPONSE", "Webhook response was invalid."
                    );
                    Assertions.assertThat(details.get("message")).isEqualTo(messages.get(failureType));
                    Assertions.assertThat(details.size()).isEqualTo(3);
                }
        );
    }

    @Test
    void persistsTerminalOccurrenceIndependentlyOfDeliveryAndAuditCommits() throws Exception {
        String eventId = UUID.randomUUID().toString();
        String payload = "{\"private\":\"request-payload-marker\"}";
        Instant httpTime = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
        TEST_RECEIVER.respondWith(400, "Unknown customer: request-payload-marker");
        Mockito.when(this.clock.instant()).thenReturn(httpTime);
        WebhookEvent webhookEvent = WebhookEvent
                .newBuilder(this.event("sensitive-details.test"))
                .setEventId(eventId)
                .setCreatedAt(httpTime.minusSeconds(600))
                .setNextEligibleAt(httpTime.minusSeconds(60))
                .setPayload(ByteBuffer.wrap(payload.getBytes(StandardCharsets.UTF_8)))
                .build();
        CountDownLatch terminalDeliveryCountDownLatch = new CountDownLatch(1);
        Mockito.doAnswer(invocationOnMock -> {
                    invocationOnMock.callRealMethod();
                    if (!terminalDeliveryCountDownLatch.await(30, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Fixture did not release terminal delivery");
                    }
                    return null;
                })
                .when(this.webhookService)
                .publishDeadLetter(Mockito.argThat(webhookRouteMessage -> Objects.equals(webhookRouteMessage.webhookEvent().getEventId(), eventId)));

        CountDownLatch writeEntered = new CountDownLatch(1);
        CountDownLatch allowWrite = new CountDownLatch(1);
        UUID eventUuid = UUID.fromString(eventId);
        Mockito.doAnswer(invocationOnMock -> {
                    writeEntered.countDown();
                    Assertions.assertThat(allowWrite.await(30, TimeUnit.SECONDS)).isTrue();
                    return invocationOnMock.callRealMethod();
                })
                .when(this.deadLetterOccurrenceService)
                .persistKafkaRecord(Mockito.argThat(valueBytes -> this.matchesFramedEvent(valueBytes, eventId)), Mockito.any());
        try (
                AdminClient adminClient = KafkaTestRecords.adminClient();
                KafkaConsumer<String, Object> sourceKafkaConsumer = this.observeNewRecords(adminClient, WebhookRoute.WEBHOOK_EVENT_TOPIC);
                KafkaConsumer<String, Object> attemptKafkaConsumer = this.observeNewRecords(adminClient, WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC);
                KafkaConsumer<String, Object> deadLetterKafkaConsumer = this.observeNewRecords(adminClient, DeadLetterTestRecords.GROUP_ID)
        ) {
            ConsumerRecord<String, Object> deadLetterConsumerRecord;
            try {
                WebhookEvent unrelatedWebhookEvent = WebhookEvent.newBuilder(this.event("unrelated.test")).setPayload(ByteBuffer.wrap(("{\"relatedEventId\":\"" + eventId + "\"}").getBytes(StandardCharsets.UTF_8))).build();
                this.producerTemplate.sendBodyAndHeader("kafka:" + DeadLetterTestRecords.GROUP_ID, unrelatedWebhookEvent, KafkaConstants.KEY, unrelatedWebhookEvent.getEndpointId());
                ConsumerRecord<String, Object> unrelatedConsumerRecord = KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, unrelatedWebhookEvent.getEventId());
                KafkaTestRecords.awaitCommit(adminClient, unrelatedConsumerRecord);
                this.assertOccurrence(unrelatedConsumerRecord, UUID.fromString(unrelatedWebhookEvent.getEventId()));
                Assertions.assertThat(writeEntered.getCount()).isEqualTo(1);

                this.sendToPartition(webhookEvent, 0);
                deadLetterConsumerRecord = KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, eventId);
                ConsumerRecord<String, Object> sourceConsumerRecord = KafkaTestRecords.awaitRecord(sourceKafkaConsumer, eventId);
                Instant recordTime = Instant.ofEpochMilli(deadLetterConsumerRecord.timestamp());
                Assertions.assertThat(recordTime).isNotIn(webhookEvent.getCreatedAt(), webhookEvent.getNextEligibleAt(), httpTime);
                Assertions.assertThat(writeEntered.await(20, TimeUnit.SECONDS)).isTrue();

                Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, sourceConsumerRecord)).isLessThanOrEqualTo(sourceConsumerRecord.offset());
                Assertions.assertThat(this.attemptRowCount(eventId)).isZero();
                terminalDeliveryCountDownLatch.countDown();
                KafkaTestRecords.awaitCommit(adminClient, sourceConsumerRecord);
                ConsumerRecord<String, Object> attemptConsumerRecord = KafkaTestRecords.awaitRecord(attemptKafkaConsumer, eventId);
                KafkaTestRecords.awaitCommit(adminClient, attemptConsumerRecord);
                Assertions.assertThat(((DeliveryAttempt) attemptConsumerRecord.value()).getAttemptedAt()).isEqualTo(httpTime);
                Assertions.assertThat(this.attemptRowCount(eventId)).isEqualTo(1);
                Assertions.assertThat(TEST_RECEIVER.awaitRequest(eventId, 1).bodyBytes()).isEqualTo(payload.getBytes(StandardCharsets.UTF_8));
                this.assertTerminalAuditWithoutReceiverResponse(eventId);
                Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, deadLetterConsumerRecord)).isLessThanOrEqualTo(deadLetterConsumerRecord.offset());
                Assertions.assertThat(this.deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventUuid, this.endpointId), 0)).isEmpty();
            } finally {
                allowWrite.countDown();
            }

            KafkaTestRecords.awaitCommit(adminClient, deadLetterConsumerRecord);
            Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, deadLetterConsumerRecord)).isEqualTo(deadLetterConsumerRecord.offset() + 1);
            DeadLetterOccurrence deadLetterOccurrence = this.assertOccurrence(deadLetterConsumerRecord, eventUuid);
            Assertions.assertThat(this.webhookEnvelopeCodec.decode(deadLetterOccurrence.storedWebhookEnvelope())).isEqualTo(WebhookEvent.newBuilder(webhookEvent).setDeliveryAttemptCount(1).build());
            Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(1);
        } finally {
            terminalDeliveryCountDownLatch.countDown();
        }
    }

    private boolean matchesFramedEvent(byte[] valueBytes, String eventId) {
        try {
            return Objects.equals(this.confluentAvroValueReader.readWebhookEvent(valueBytes).getEventId(), eventId);
        } catch (InvalidWebhookEnvelopeException exception) {
            return false;
        }
    }

    @Test
    void storesTerminalInputWithoutDeliveryChecksOrSideEffects() throws Exception {
        Instant recordTime = Instant.now().minus(Duration.ofHours(1)).truncatedTo(ChronoUnit.MILLIS);
        List<TerminalInput> terminalInputs = List.of(
                new TerminalInput(1, 0, recordTime.minusSeconds(1), true),
                new TerminalInput(4, 3, recordTime.minusSeconds(1), true),
                new TerminalInput(4, 3, recordTime.plus(Duration.ofDays(2)), true),
                new TerminalInput(4, 3, null, true),
                new TerminalInput(5, 4, null, true),
                new TerminalInput(-1, 3, null, false),
                new TerminalInput(4, -1, null, false)
        );
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        String[] topics = DeadLetterTestRecords.APPLICATION_TOPICS.toArray(String[]::new);
        List<UUID> occurrenceIds = new ArrayList<>();

        try (AdminClient adminClient = KafkaTestRecords.adminClient(); KafkaProducer<String, byte[]> kafkaProducer = KafkaTestRecords.rawProducer()) {
            Map<TopicPartition, Long> offsetsBefore = KafkaTestRecords.endOffsets(adminClient, topics);
            Map<TopicPartition, Long> expectedOffsets = new HashMap<>(offsetsBefore);
            TopicPartition topicPartition = new TopicPartition(DeadLetterTestRecords.GROUP_ID, 0);
            try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(offsetsBefore)) {
                for (TerminalInput terminalInput : terminalInputs) {
                    UUID eventId = UUID.fromString("abcdefab-" + UUID.randomUUID().toString().substring(9));
                    String uppercaseEventId = eventId.toString().toUpperCase(Locale.ROOT);
                    GenericRecord genericRecord = DeadLetterTestRecords.terminalDatum(uppercaseEventId, 0, terminalInput.nextEligibleAt());
                    genericRecord.put("eventType", "direct-storage.test");
                    genericRecord.put("deliveryAttemptCount", terminalInput.deliveryAttemptCount());
                    genericRecord.put("retryCount", terminalInput.retryCount());
                    byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(genericRecord);
                    Headers headers = new RecordHeaders().add("signing-secret", SIGNING_SECRET.getBytes(StandardCharsets.UTF_8)).add("__value_schema_id", ByteBuffer.allocate(Integer.BYTES).putInt(Integer.MAX_VALUE).array());
                    RecordMetadata recordMetadata = DeadLetterTestRecords.send(kafkaProducer, topicPartition, recordTime, WebhookEnvelopeFixtures.ENDPOINT_ID, WebhookEnvelopeFixtures.frame(writerSchemaId, datumBytes), headers);
                    expectedOffsets.compute(topicPartition, (_, offset) -> offset + 1);
                    ConsumerRecord<String, Object> consumerRecord = KafkaTestRecords.awaitRecord(kafkaConsumer, uppercaseEventId);
                    Assertions.assertThat(consumerRecord.topic()).isEqualTo(DeadLetterTestRecords.GROUP_ID);
                    Assertions.assertThat(consumerRecord.partition()).isEqualTo(topicPartition.partition());
                    Assertions.assertThat(consumerRecord.offset()).isEqualTo(recordMetadata.offset());
                    Assertions.assertThat(consumerRecord.timestamp()).isEqualTo(recordTime.toEpochMilli());
                    KafkaTestRecords.awaitCommit(adminClient, consumerRecord);
                    Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, consumerRecord)).isEqualTo(recordMetadata.offset() + 1);

                    DeadLetterOccurrence deadLetterOccurrence = this.assertOccurrence(consumerRecord, eventId);
                    occurrenceIds.add(deadLetterOccurrence.occurrenceId());
                    Assertions.assertThat(deadLetterOccurrence.replayCountersValid()).isEqualTo(terminalInput.replayCountersValid());
                    Assertions.assertThat(deadLetterOccurrence.storedWebhookEnvelope().datumBytes()).containsExactly(datumBytes);
                    Assertions.assertThat(deadLetterOccurrence.storedWebhookEnvelope().writerSchemaId()).isEqualTo(writerSchemaId);
                    WebhookEvent storedWebhookEvent = this.webhookEnvelopeCodec.decode(deadLetterOccurrence.storedWebhookEnvelope());
                    Assertions.assertThat(storedWebhookEvent.getDeliveryAttemptCount()).isEqualTo(terminalInput.deliveryAttemptCount());
                    Assertions.assertThat(storedWebhookEvent.getRetryCount()).isEqualTo(terminalInput.retryCount());
                    Assertions.assertThat(storedWebhookEvent.getNextEligibleAt()).isEqualTo(terminalInput.nextEligibleAt());
                    Assertions.assertThat(TEST_RECEIVER.count(uppercaseEventId)).isZero();
                    Assertions.assertThat(TEST_RECEIVER.count(eventId.toString())).isZero();
                    Assertions.assertThat(this.cassandraTestRows.attemptCount(eventId.toString())).isZero();
                }
            }
            Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, topics)).isEqualTo(expectedOffsets);
        }
        Assertions.assertThat(occurrenceIds).hasSize(7).doesNotHaveDuplicates();
    }

    private DeadLetterOccurrence assertOccurrence(ConsumerRecord<String, Object> consumerRecord, UUID eventId) {
        DeliveryKey deliveryKey = CassandraTestRows.deliveryKey(eventId, UUID.fromString(consumerRecord.key()));
        DeadLetterOccurrence deadLetterOccurrence = this.deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(deliveryKey, 0).orElseThrow();
        Assertions.assertThat(deadLetterOccurrence.occurrenceId()).isNotNull().isNotEqualTo(eventId);
        Assertions.assertThat(deadLetterOccurrence.deliveryKey()).isEqualTo(deliveryKey);
        Assertions.assertThat(deadLetterOccurrence.replayCount()).isZero();
        Assertions.assertThat(deadLetterOccurrence.deadLetteredAt()).isEqualTo(Instant.ofEpochMilli(consumerRecord.timestamp()));
        Assertions.assertThat(this.cassandraTestRows.canonicalRows(deliveryKey)).hasSize(1);
        return deadLetterOccurrence;
    }

    private void assertTerminalAuditWithoutReceiverResponse(String eventId) {
        Map<String, Object> attemptColumns = this.cassandraTestRows.attempts(this.deliveryKey(eventId), "*").getFirst();
        Assertions.assertThat(attemptColumns).containsEntry("retry_count", 0).containsEntry("replay_count", 0).containsEntry("dead_lettered", true).containsEntry("outcome", "PERMANENT_FAILURE").containsEntry("http_status", 400);
        Assertions.assertThat(attemptColumns.get("details")).isEqualTo(Map.of("type", "HTTP_FAILURE"));
    }

    @Test
    void processesOnePartitionSequentiallyAndDifferentPartitionsConcurrently() throws Exception {
        List<TopicPartition> topicPartitions = awaitPartitionsAssignedToDifferentConsumers(WebhookRoute.WEBHOOK_EVENT_TOPIC);
        int sequentialPartition = topicPartitions.getFirst().partition();
        int parallelPartition = topicPartitions.getLast().partition();
        WebhookEvent firstWebhookEvent = this.event("same-partition-first");
        WebhookEvent secondWebhookEvent = this.event("same-partition-second");
        WebhookEvent parallelWebhookEvent = this.event("different-partition");
        TEST_RECEIVER.blockResponses();
        try {
            this.sendToPartition(firstWebhookEvent, sequentialPartition);
            this.sendToPartition(secondWebhookEvent, sequentialPartition);
            this.sendToPartition(parallelWebhookEvent, parallelPartition);

            TEST_RECEIVER.awaitRequests(firstWebhookEvent.getEventId(), parallelWebhookEvent.getEventId());
            Assertions.assertThat(TEST_RECEIVER.count(secondWebhookEvent.getEventId())).isZero();
        } finally {
            TEST_RECEIVER.releaseResponses();
        }

        for (WebhookEvent webhookEvent : List.of(firstWebhookEvent, secondWebhookEvent, parallelWebhookEvent)) {
            this.awaitAttemptRows(webhookEvent.getEventId(), 1);
        }
    }

    private void sendToPartition(WebhookEvent webhookEvent, int partition) {
        this.producerTemplate.sendBodyAndHeaders("kafka:" + WebhookRoute.WEBHOOK_EVENT_TOPIC, webhookEvent, Map.of(KafkaConstants.KEY, webhookEvent.getEndpointId(), KafkaConstants.PARTITION_KEY, partition));
    }

    @Test
    void duplicateSourceDeliveryPostsAgainWithoutDuplicatingThePersistedAttemptNumber() throws Exception {
        String eventId = UUID.randomUUID().toString();
        WebhookEvent webhookEvent = new WebhookEvent(eventId, "duplicate.test", TENANT_ID, this.endpointId.toString(), Instant.now(), ByteBuffer.wrap("{\"duplicate\":true}".getBytes(StandardCharsets.UTF_8)), 0, null, 0, 0, 0, null);

        try (
                AdminClient adminClient = KafkaTestRecords.adminClient();
                KafkaProducer<String, Object> kafkaProducer = KafkaTestRecords.confluentProducer();
                KafkaConsumer<String, Object> attemptKafkaConsumer = this.observeNewRecords(adminClient, WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC)
        ) {
            List<UUID> publishedAttemptIds = new ArrayList<>();
            for (int delivery = 1; delivery <= 2; delivery++) {
                kafkaProducer.send(new ProducerRecord<>(WebhookRoute.WEBHOOK_EVENT_TOPIC, webhookEvent.getEndpointId(), webhookEvent)).get(15, TimeUnit.SECONDS);
                ConsumerRecord<String, Object> attemptRecord = KafkaTestRecords.awaitRecord(attemptKafkaConsumer, eventId);
                KafkaTestRecords.awaitCommit(adminClient, attemptRecord);
                DeliveryAttempt publishedAttempt = (DeliveryAttempt) attemptRecord.value();
                Assertions.assertThat(publishedAttempt.getAttemptNumber()).isEqualTo(1);
                publishedAttemptIds.add(UUID.fromString(publishedAttempt.getAttemptId()));
                Assertions.assertThat(TEST_RECEIVER.awaitRequest(eventId, delivery).webhookId()).isEqualTo(eventId);
            }

            Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(2);
            Assertions.assertThat(publishedAttemptIds).doesNotHaveDuplicates();
            Assertions.assertThat(this.cassandraTestRows.attempts(this.deliveryKey(eventId), "attempt_id, attempt_number")).containsExactly(Map.of("attempt_id", publishedAttemptIds.getFirst(), "attempt_number", 1));
        }
    }

    @Test
    void declaresTopicsWithTheExpectedPartitioningAndRetention() throws Exception {
        List<String> topics = DeadLetterTestRecords.APPLICATION_TOPICS;
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            Map<String, TopicDescription> topicDescriptions = adminClient.describeTopics(topics).allTopicNames().get(10, TimeUnit.SECONDS);
            Assertions.assertThat(topicDescriptions.keySet()).containsExactlyInAnyOrderElementsOf(topics);
            Assertions.assertThat(topicDescriptions.values()).allSatisfy(topicDescription -> {
                Assertions.assertThat(topicDescription.partitions()).hasSize(12);
                Assertions.assertThat(topicDescription.partitions()).allSatisfy(topicPartitionInfo -> Assertions.assertThat(topicPartitionInfo.replicas()).hasSize(1));
            });

            Map<String, String> expectedRetentions = Map.of(
                    "webhook-events", "604800000",
                    "persist-delivery-attempt", "2592000000",
                    "webhook-events-retry-1m", "604800000",
                    "webhook-events-retry-10m", "604800000",
                    "webhook-events-retry-1h", "604800000",
                    "webhook-events-dead-letter", "2592000000"
            );
            List<ConfigResource> configResources = topics.stream().map(topic -> new ConfigResource(ConfigResource.Type.TOPIC, topic)).toList();
            Map<ConfigResource, Config> configs = adminClient.describeConfigs(configResources).all().get(10, TimeUnit.SECONDS);
            for (ConfigResource configResource : configResources) {
                Assertions.assertThat(configValue(configs.get(configResource), TopicConfig.CLEANUP_POLICY_CONFIG)).isEqualTo(TopicConfig.CLEANUP_POLICY_DELETE);
                Assertions.assertThat(configValue(configs.get(configResource), TopicConfig.RETENTION_MS_CONFIG)).isEqualTo(expectedRetentions.get(configResource.name()));
            }
            assertActiveTopicNamedGroups(adminClient);
        }
        List<KafkaEndpoint> kafkaEndpoints = this.camelContext.getRoutes().stream().map(Route::getEndpoint).filter(KafkaEndpoint.class::isInstance).map(KafkaEndpoint.class::cast).toList();
        Assertions.assertThat(kafkaEndpoints).extracting(kafkaEndpoint -> kafkaEndpoint.getConfiguration().getTopic()).containsExactlyInAnyOrderElementsOf(topics);
        for (String topic : topics) {
            String routeId = KafkaTestRecords.consumerRoute(topic);
            Assertions.assertThat(this.camelContext.getRouteController().getRouteStatus(routeId).isStarted()).as(routeId).isTrue();
            KafkaEndpoint kafkaEndpoint = (KafkaEndpoint) this.camelContext.getRoute(routeId).getEndpoint();
            Assertions.assertThat(kafkaEndpoint.getConfiguration().getGroupId()).isEqualTo(topic);
            boolean deadLetterTopic = Objects.equals(topic, DeadLetterTestRecords.GROUP_ID);
            Assertions.assertThat(kafkaEndpoint.getConfiguration().getValueDeserializer()).isEqualTo(ByteArrayDeserializer.class.getName());
            if (deadLetterTopic) {
                Assertions.assertThat(kafkaEndpoint.getKafkaClientFactory()).isSameAs(this.deadLetterKafkaClientFactory).isNotSameAs(this.deliveryAttemptKafkaClientFactory);
            } else if (Objects.equals(topic, WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC)) {
                Assertions.assertThat(kafkaEndpoint.getKafkaClientFactory()).isSameAs(this.deliveryAttemptKafkaClientFactory);
            } else {
                Assertions.assertThat(kafkaEndpoint.getKafkaClientFactory()).isExactlyInstanceOf(DefaultKafkaClientFactory.class);
            }
        }
    }

    private static void assertActiveTopicNamedGroups(AdminClient adminClient) throws InterruptedException {
        List<String> topics = DeadLetterTestRecords.APPLICATION_TOPICS;
        ListGroupsOptions listGroupsOptions = ListGroupsOptions.forConsumerGroups().inGroupStates(Set.of(GroupState.STABLE, GroupState.PREPARING_REBALANCE, GroupState.COMPLETING_REBALANCE));
        Instant deadline = Instant.now().plusSeconds(25);
        while (Instant.now().isBefore(deadline)) {
            try {
                List<String> groupIds = adminClient.listGroups(listGroupsOptions).all().get(2, TimeUnit.SECONDS).stream().map(GroupListing::groupId).toList();
                List<ConsumerGroupDescription> applicationGroups = adminClient
                        .describeConsumerGroups(groupIds)
                        .all()
                        .get(2, TimeUnit.SECONDS)
                        .values()
                        .stream()
                        .filter(consumerGroupDescription -> consumerGroupDescription.members().stream().anyMatch(CoreWebhookDeliveryLoopIntegrationTests::isApplicationMember))
                        .toList();
                List<String> stableGroupIds = applicationGroups.stream().filter(consumerGroupDescription -> Objects.equals(consumerGroupDescription.groupState(), GroupState.STABLE)).map(ConsumerGroupDescription::groupId).toList();
                if (stableGroupIds.containsAll(topics)) {
                    Assertions.assertThat(applicationGroups).extracting(ConsumerGroupDescription::groupId).containsExactlyInAnyOrderElementsOf(topics);
                    for (ConsumerGroupDescription consumerGroupDescription : applicationGroups) {
                        List<String> assignedTopics = consumerGroupDescription
                                .members()
                                .stream()
                                .filter(CoreWebhookDeliveryLoopIntegrationTests::isApplicationMember)
                                .flatMap(memberDescription -> memberDescription.assignment().topicPartitions().stream())
                                .map(TopicPartition::topic)
                                .toList();
                        Assertions.assertThat(assignedTopics).hasSize(12).containsOnly(consumerGroupDescription.groupId());
                    }
                    return;
                }
            } catch (ExecutionException | TimeoutException exception) {
                // The groups can be absent or rebalancing at startup.
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Application consumer groups did not become stable: " + topics);
    }

    private static boolean isApplicationMember(MemberDescription memberDescription) {
        return Objects.equals(memberDescription.clientId(), KAFKA_CLIENT_ID);
    }

    @Test
    void servesTheMockWebhookReceiverWithTheConfiguredSecret() throws Exception {
        byte[] bodyBytes = "{\"receiver\":\"é\"}".getBytes(StandardCharsets.UTF_8);
        Mockito.when(this.clock.instant()).thenReturn(Instant.ofEpochSecond(1_700_000_000L));
        String validSignature = "v1,32ULFHFh1wXI0KkMic9wq0iyvl0zQPZ1c8+PN6ODKQg=";

        Assertions.assertThat(this.postReceiver(bodyBytes, "receiver-event", "1700000000", validSignature).statusCode()).isEqualTo(204);
    }

    private HttpResponse<String> postEvent(String body) throws IOException, InterruptedException {
        HttpRequest httpRequest = HttpRequest
                .newBuilder()
                .uri(URI.create("http://localhost:" + this.serverPort + "/api/events"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        return HttpClient.newHttpClient().send(httpRequest, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> postReceiver(byte[] bodyBytes, String webhookId, String timestamp, String signature) throws IOException, InterruptedException {
        HttpRequest httpRequest = HttpRequest
                .newBuilder()
                .uri(URI.create("http://localhost:" + this.serverPort + "/api/mocked-webhook-receiver"))
                .header("Content-Type", "application/json")
                .header("webhook-id", webhookId)
                .header("webhook-timestamp", timestamp)
                .header("webhook-signature", signature)
                .POST(HttpRequest.BodyPublishers.ofByteArray(bodyBytes))
                .build();
        return HttpClient.newHttpClient().send(httpRequest, HttpResponse.BodyHandlers.ofString());
    }

    private KafkaConsumer<String, Object> observeNewRecords(AdminClient adminClient, String topic) throws Exception {
        return KafkaTestRecords.consumer(KafkaTestRecords.endOffsets(adminClient, topic));
    }

    private static List<TopicPartition> awaitPartitionsAssignedToDifferentConsumers(String topic) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(15);
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            while (Instant.now().isBefore(deadline)) {
                try {
                    ConsumerGroupDescription consumerGroupDescription = adminClient.describeConsumerGroups(List.of(topic)).describedGroups().get(topic).get(2, TimeUnit.SECONDS);
                    if (Objects.equals(consumerGroupDescription.groupState(), GroupState.STABLE) && consumerGroupDescription.members().size() == 2) {
                        List<TopicPartition> topicPartitions = consumerGroupDescription
                                .members()
                                .stream()
                                .filter(CoreWebhookDeliveryLoopIntegrationTests::isApplicationMember)
                                .flatMap(memberDescription -> memberDescription.assignment().topicPartitions().stream().filter(topicPartition -> Objects.equals(topicPartition.topic(), topic)).limit(1))
                                .toList();
                        if (topicPartitions.size() == 2) {
                            return topicPartitions;
                        }
                    }
                } catch (ExecutionException | TimeoutException exception) {
                    // The group can be absent or rebalancing while the application consumers start.
                }
                Thread.sleep(50L);
            }
        }
        throw new AssertionError("Expected two application consumers with partitions assigned in stable group " + topic);
    }

    private DeliveryKey deliveryKey(String eventId) {
        return CassandraTestRows.deliveryKey(UUID.fromString(eventId), this.endpointId);
    }

    private static DeliveryKey ingestDeliveryKey(String eventId) {
        return CassandraTestRows.deliveryKey(UUID.fromString(eventId), UUID.fromString(INGEST_ENDPOINT_ID));
    }

    private void awaitAttemptRows(String eventId, int expectedCount) throws InterruptedException {
        this.cassandraTestRows.awaitAttempts(this.deliveryKey(eventId), expectedCount, "attempt_number");
    }

    private int attemptRowCount(String eventId) {
        return this.cassandraTestRows.attemptCount(this.deliveryKey(eventId));
    }

    private static void assertInitialAuditFields(Map<String, Object> attemptColumns) {
        Assertions.assertThat(attemptColumns).containsEntry("retry_count", 0).containsEntry("replay_count", 0).containsEntry("dead_lettered", false);
    }

    private static byte[] bytes(ByteBuffer byteBuffer) {
        ByteBuffer duplicateByteBuffer = byteBuffer.duplicate();
        byte[] bytes = new byte[duplicateByteBuffer.remaining()];
        duplicateByteBuffer.get(bytes);
        return bytes;
    }

    private WebhookEvent event(String eventType) {
        return new WebhookEvent(
                UUID.randomUUID().toString(),
                eventType,
                TENANT_ID,
                this.endpointId.toString(),
                Instant.now(),
                ByteBuffer.wrap(("{\"eventType\":\"" + eventType + "\"}").getBytes(StandardCharsets.UTF_8)),
                0,
                null,
                0,
                0,
                0,
                null
        );
    }

    private static String configValue(Config config, String key) {
        ConfigEntry configEntry = config.get(key);
        return Objects.isNull(configEntry) ? null : configEntry.value();
    }

    private record TerminalInput(int deliveryAttemptCount, int retryCount, Instant nextEligibleAt, boolean replayCountersValid) {}

    private record CapturedRequest(byte[] bodyBytes, String eventType, String webhookId, String timestamp, String signature, String contentType) {}

    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    private static final class TestReceiver implements AutoCloseable {

        private final HttpServer httpServer;
        private final ExecutorService executorService;
        private final ConcurrentLinkedQueue<CapturedRequest> capturedRequests = new ConcurrentLinkedQueue<>();
        private final AtomicInteger responseStatusCounter = new AtomicInteger(204);
        private volatile String retryableEventId;
        private volatile TransportFailure transportFailure;
        private volatile byte[] responseBodyBytes = new byte[0];
        private volatile CountDownLatch responseCountDownLatch;

        static TestReceiver start() {
            try {
                HttpServer httpServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
                ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor();
                TestReceiver testReceiver = new TestReceiver(httpServer, executorService);
                httpServer.createContext("/webhook", testReceiver::handle);
                httpServer.setExecutor(executorService);
                httpServer.start();
                return testReceiver;
            } catch (IOException exception) {
                throw new IllegalStateException("Could not start integration receiver", exception);
            }
        }

        String uri() {
            return "http://localhost:" + this.httpServer.getAddress().getPort() + "/webhook";
        }

        void respondWith(int responseStatus) {
            this.responseStatusCounter.set(responseStatus);
        }

        void respondWith(int responseStatus, String body) {
            this.responseStatusCounter.set(responseStatus);
            this.responseBodyBytes = body.getBytes(StandardCharsets.UTF_8);
        }

        void failOnly(String eventId) {
            this.retryableEventId = eventId;
        }

        void clearRetryableFailure() {
            this.retryableEventId = null;
        }

        void failTransportOnly(String eventId, boolean timeout) {
            this.transportFailure = new TransportFailure(eventId, timeout, new CountDownLatch(1));
        }

        void clearTransportFailure() {
            TransportFailure transportFailure = this.transportFailure;
            if (Objects.nonNull(transportFailure)) {
                transportFailure.responseCountDownLatch().countDown();
            }
            this.transportFailure = null;
        }

        void blockResponses() {
            this.responseCountDownLatch = new CountDownLatch(1);
        }

        void releaseResponses() {
            CountDownLatch responseCountDownLatch = this.responseCountDownLatch;
            if (Objects.nonNull(responseCountDownLatch)) {
                responseCountDownLatch.countDown();
            }
        }

        void reset() {
            this.releaseResponses();
            this.capturedRequests.clear();
            this.responseStatusCounter.set(204);
            this.clearRetryableFailure();
            this.clearTransportFailure();
            this.responseBodyBytes = new byte[0];
            this.responseCountDownLatch = null;
        }

        int count(String eventId) {
            return (int) this.capturedRequests.stream().filter(capturedRequest -> Objects.equals(eventId, capturedRequest.webhookId())).count();
        }

        CapturedRequest awaitRequest(String eventId, int expectedCount) throws InterruptedException {
            Instant deadline = Instant.now().plusSeconds(30);
            while (Instant.now().isBefore(deadline)) {
                List<CapturedRequest> matchingCapturedRequests = this.capturedRequests.stream().filter(capturedRequest -> Objects.equals(eventId, capturedRequest.webhookId())).toList();
                if (matchingCapturedRequests.size() >= expectedCount) {
                    return matchingCapturedRequests.get(expectedCount - 1);
                }
                Thread.sleep(25L);
            }
            throw new AssertionError("Expected " + expectedCount + " requests for event " + eventId);
        }

        void awaitRequests(String... eventIds) throws InterruptedException {
            Instant deadline = Instant.now().plusSeconds(4);
            while (Instant.now().isBefore(deadline)) {
                boolean allReceived = Stream.of(eventIds).allMatch(eventId -> this.count(eventId) >= 1);
                if (allReceived) {
                    return;
                }
                Thread.sleep(25L);
            }
            throw new AssertionError("Expected requests for events " + List.of(eventIds));
        }

        private void handle(HttpExchange httpExchange) throws IOException {
            byte[] bodyBytes = httpExchange.getRequestBody().readAllBytes();
            String eventId = httpExchange.getRequestHeaders().getFirst("webhook-id");
            this.capturedRequests.add(new CapturedRequest(
                    bodyBytes,
                    httpExchange.getRequestHeaders().getFirst("webhook-event-type"),
                    eventId,
                    httpExchange.getRequestHeaders().getFirst("webhook-timestamp"),
                    httpExchange.getRequestHeaders().getFirst("webhook-signature"),
                    httpExchange.getRequestHeaders().getFirst("Content-Type")
            ));
            try (httpExchange) {
                TransportFailure transportFailure = this.transportFailure;
                if (Objects.nonNull(transportFailure) && Objects.equals(transportFailure.eventId(), eventId)) {
                    if (transportFailure.timeout()) {
                        transportFailure.responseCountDownLatch().await(30, TimeUnit.SECONDS);
                    }
                    return;
                }
                CountDownLatch responseCountDownLatch = this.responseCountDownLatch;
                if (Objects.nonNull(responseCountDownLatch)) {
                    responseCountDownLatch.await(10, TimeUnit.SECONDS);
                }
                int responseStatus = Objects.nonNull(eventId) && Objects.equals(eventId, this.retryableEventId) ? 503 : this.responseStatusCounter.get();
                if (responseStatus == 302) {
                    httpExchange.getResponseHeaders().add("Location", "/redirect-target");
                }
                byte[] responseBytes = this.responseBodyBytes;
                httpExchange.sendResponseHeaders(responseStatus, responseBytes.length == 0 ? -1L : responseBytes.length);
                if (responseBytes.length > 0) {
                    httpExchange.getResponseBody().write(responseBytes);
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void close() {
            this.releaseResponses();
            this.httpServer.stop(0);
            this.executorService.shutdownNow();
        }

        private record TransportFailure(String eventId, boolean timeout, CountDownLatch responseCountDownLatch) {}
    }
}
