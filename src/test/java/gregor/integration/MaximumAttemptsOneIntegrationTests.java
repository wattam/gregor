package gregor.integration;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEvent;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.route.WebhookRoute;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.Strings;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Import(CassandraTestRows.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "gregor.webhook.maximum-attempts=1")
class MaximumAttemptsOneIntegrationTests {

    private static final String DEAD_LETTER_TOPIC = "webhook-events-dead-letter";
    private static final TestReceiver TEST_RECEIVER = TestReceiver.start();

    @LocalServerPort
    private int serverPort;
    @Autowired
    private CassandraTestRows cassandraTestRows;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private RequestMappingHandlerMapping requestMappingHandlerMapping;
    @Autowired
    private DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;
    @Autowired
    private WebhookEnvelopeCodec webhookEnvelopeCodec;

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry dynamicPropertyRegistry) {
        dynamicPropertyRegistry.add("spring.kafka.bootstrap-servers", KafkaTestRecords::brokers);
        dynamicPropertyRegistry.add("spring.kafka.admin.auto-create", () -> "true");
        dynamicPropertyRegistry.add("camel.component.kafka.brokers", KafkaTestRecords::brokers);
        dynamicPropertyRegistry.add("camel.component.kafka.consumers-count", () -> "1");
        dynamicPropertyRegistry.add("camel.component.kafka.auto-commit-enable", () -> "false");
        dynamicPropertyRegistry.add("camel.component.kafka.allow-manual-commit", () -> "true");
        dynamicPropertyRegistry.add("camel.component.kafka.break-on-first-error", () -> "true");
        dynamicPropertyRegistry.add("camel.component.kafka.auto-offset-reset", () -> "earliest");
        dynamicPropertyRegistry.add("camel.component.kafka.max-poll-records", () -> "1");
        dynamicPropertyRegistry.add("camel.main.auto-startup", () -> "true");
        dynamicPropertyRegistry.add("camel.component.kafka.request-required-acks", () -> "all");

        dynamicPropertyRegistry.add("gregor.kafka.listener-concurrency", () -> "1");
        dynamicPropertyRegistry.add("gregor.webhook.tenant-id", () -> "00000000-0000-0000-0000-000000000001");
        dynamicPropertyRegistry.add("gregor.webhook.endpoint-id", () -> "00000000-0000-0000-0000-000000000002");
        dynamicPropertyRegistry.add("gregor.webhook.receiver-url", TEST_RECEIVER::uri);
        dynamicPropertyRegistry.add("gregor.webhook.signing-secret", () -> "whsec_MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=");
        dynamicPropertyRegistry.add("gregor.webhook.connection-timeout", () -> "2s");
        dynamicPropertyRegistry.add("gregor.webhook.response-timeout", () -> "5s");
        dynamicPropertyRegistry.add("gregor.webhook.receiver-timestamp-tolerance", () -> "5m");
    }

    @AfterAll
    static void stopReceiver() {
        TEST_RECEIVER.close();
    }

    @Test
    void configuredMaximumOfOneDeadLettersTheInitialRetryableFailure() throws Exception {
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            Map<TopicPartition, Long> retryOffsets = KafkaTestRecords.retryEndOffsets(adminClient);
            Map<TopicPartition, Long> expectedDeadLetterOffsets = new HashMap<>(KafkaTestRecords.endOffsets(adminClient, DEAD_LETTER_TOPIC));
            try (
                    KafkaConsumer<String, Object> sourceKafkaConsumer = KafkaTestRecords.consumer(KafkaTestRecords.endOffsets(adminClient, WebhookRoute.WEBHOOK_EVENT_TOPIC));
                    KafkaConsumer<String, Object> deadLetterKafkaConsumer = KafkaTestRecords.consumer(expectedDeadLetterOffsets)
            ) {
                String eventId = this.postEvent();
                ConsumerRecord<String, Object> inputConsumerRecord = KafkaTestRecords.awaitRecord(sourceKafkaConsumer, eventId);
                KafkaTestRecords.awaitCommit(adminClient, inputConsumerRecord);
                Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(1);
                WebhookEvent inputWebhookEvent = (WebhookEvent) inputConsumerRecord.value();
                ConsumerRecord<String, Object> deadLetterConsumerRecord = KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, eventId);
                Assertions.assertThat(deadLetterConsumerRecord.topic()).isEqualTo(DEAD_LETTER_TOPIC);
                Assertions.assertThat(deadLetterConsumerRecord.key()).isEqualTo(inputWebhookEvent.getEndpointId());
                Assertions.assertThat(deadLetterConsumerRecord.value()).isEqualTo(WebhookEvent.newBuilder(inputWebhookEvent).setDeliveryAttemptCount(1).build());
                Assertions.assertThat(((WebhookEvent) deadLetterConsumerRecord.value()).getNextEligibleAt()).isNull();
                expectedDeadLetterOffsets.compute(new TopicPartition(DEAD_LETTER_TOPIC, deadLetterConsumerRecord.partition()), (_, offset) -> offset + 1);
                Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, DEAD_LETTER_TOPIC)).isEqualTo(expectedDeadLetterOffsets);
                Assertions.assertThat(this.awaitAttemptRow(eventId))
                        .containsEntry("attempt_number", 1)
                        .containsEntry("outcome", "RETRYABLE_FAILURE")
                        .containsEntry("http_status", 503)
                        .containsEntry("retry_count", 0)
                        .containsEntry("replay_count", 0)
                        .containsEntry("dead_lettered", true);
                Assertions.assertThat(KafkaTestRecords.retryEndOffsets(adminClient)).isEqualTo(retryOffsets);
                KafkaTestRecords.awaitCommit(adminClient, deadLetterConsumerRecord);
                UUID eventUuid = UUID.fromString(eventId);
                DeadLetterOccurrence deadLetterOccurrence = this.deadLetterOccurrenceRepository.findByEventIdAndReplayCount(eventUuid, 0).orElseThrow();
                Assertions.assertThat(deadLetterOccurrence.occurrenceId()).isNotNull().isNotEqualTo(eventUuid);
                Assertions.assertThat(deadLetterOccurrence.deadLetteredAt()).isEqualTo(Instant.ofEpochMilli(deadLetterConsumerRecord.timestamp()));
                Assertions.assertThat(deadLetterOccurrence.replayAccepted()).isFalse();
                Assertions.assertThat(this.webhookEnvelopeCodec.decode(deadLetterOccurrence.storedWebhookEnvelope())).isEqualTo(deadLetterConsumerRecord.value());
            }
        }
    }

    @Test
    void exposesOnlyTheTwoExistingApplicationHttpEndpoints() {
        List<RequestMappingInfo> requestMappingInfos = this.requestMappingHandlerMapping
                .getHandlerMethods()
                .entrySet()
                .stream()
                .filter(entry -> Strings.CS.startsWith(entry.getValue().getBeanType().getPackageName(), "gregor."))
                .map(Map.Entry::getKey)
                .toList();
        Assertions.assertThat(requestMappingInfos)
                .extracting(requestMappingInfo -> Assertions.tuple(requestMappingInfo.getPatternValues(), requestMappingInfo.getMethodsCondition().getMethods()))
                .containsExactlyInAnyOrder(Assertions.tuple(Set.of("/api/events"), Set.of(RequestMethod.POST)), Assertions.tuple(Set.of("/api/mocked-webhook-receiver"), Set.of(RequestMethod.POST)));
    }

    private String postEvent() throws Exception {
        HttpRequest httpRequest = HttpRequest
                .newBuilder()
                .uri(URI.create("http://localhost:" + this.serverPort + "/api/events"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"eventType\":\"single-attempt.test\",\"payload\":{}}", StandardCharsets.UTF_8))
                .build();

        HttpResponse<String> httpResponse = HttpClient.newHttpClient().send(httpRequest, HttpResponse.BodyHandlers.ofString());

        Assertions.assertThat(httpResponse.statusCode()).isEqualTo(202);
        return this.objectMapper.readTree(httpResponse.body()).get("eventId").asString();
    }

    private Map<String, Object> awaitAttemptRow(String eventId) throws InterruptedException {
        return this.cassandraTestRows.awaitAttempts(eventId, 1, CassandraTestRows.AUDIT_RESULT_COLUMNS).getFirst();
    }

    private record CapturedRequest(String webhookId) {
    }

    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    private static final class TestReceiver implements AutoCloseable {

        private final HttpServer httpServer;
        private final ExecutorService executorService;
        private final ConcurrentLinkedQueue<CapturedRequest> capturedRequests = new ConcurrentLinkedQueue<>();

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
                throw new IllegalStateException("Could not start maximum-attempts receiver", exception);
            }
        }

        String uri() {
            return "http://localhost:" + this.httpServer.getAddress().getPort() + "/webhook";
        }

        int count(String eventId) {
            return (int) this.capturedRequests.stream().filter(capturedRequest -> Objects.equals(eventId, capturedRequest.webhookId())).count();
        }

        private void handle(HttpExchange httpExchange) throws IOException {
            httpExchange.getRequestBody().readAllBytes();
            this.capturedRequests.add(new CapturedRequest(httpExchange.getRequestHeaders().getFirst("webhook-id")));
            try (httpExchange) {
                httpExchange.sendResponseHeaders(503, -1L);
            }
        }

        @Override
        public void close() {
            this.httpServer.stop(0);
            this.executorService.shutdownNow();
        }
    }
}
