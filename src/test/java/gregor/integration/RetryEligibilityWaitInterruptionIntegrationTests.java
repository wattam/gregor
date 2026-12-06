package gregor.integration;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import gregor.avro.WebhookEvent;
import gregor.dto.WebhookRouteMessage;
import gregor.route.WebhookRoute;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import org.apache.camel.CamelContext;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.spi.RouteController;
import org.apache.camel.test.spring.junit5.CamelSpringBootTest;
import org.apache.camel.test.spring.junit5.UseAdviceWith;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

@UseAdviceWith
@CamelSpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ContextConfiguration(initializers = KafkaFixtureBrokerInitializer.class)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "camel.main.auto-startup=false",
                "camel.component.kafka.max-poll-interval-ms=4500000",
                // End idle polls promptly and bound forced shutdown while a record is waiting.
                "camel.component.kafka.poll-timeout-ms=100",
                "camel.component.kafka.shutdown-timeout=1000",
                "spring.kafka.admin.auto-create=false"
        }
)
class RetryEligibilityWaitInterruptionIntegrationTests {

    private static final Instant INITIAL_INSTANT = Instant.parse("2026-07-25T12:00:00Z");
    private static final String TENANT_ID = "00000000-0000-0000-0000-000000000001";
    private static final String ENDPOINT_ID = "00000000-0000-0000-0000-000000000002";
    private static final String RETRY_ROUTE_ID = KafkaTestRecords.consumerRoute(WebhookRoute.WEBHOOK_EVENT_RETRY_1M_TOPIC);
    private static final TestReceiver TEST_RECEIVER = TestReceiver.start();

    @Autowired
    private CamelContext camelContext;
    @MockitoSpyBean
    private Clock clock;

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry dynamicPropertyRegistry) {
        dynamicPropertyRegistry.add("gregor.webhook.receiver-url", TEST_RECEIVER::uri);
        dynamicPropertyRegistry.add("gregor.webhook.response-timeout", () -> "15s");
    }

    @AfterAll
    static void stopReceiver() {
        TEST_RECEIVER.close();
    }

    @Test
    void interruptsAWaitThenRedeliversAndCommitsOnlyAfterRecoveredDelivery() throws Exception {
        String topicPrefix = "gregor-it-retry-interruption-" + UUID.randomUUID();
        String retryTopic = topicPrefix + "-retry";
        String auditTopic = topicPrefix + "-audit";
        List<String> topics = List.of(retryTopic, auditTopic);
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            adminClient.createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(15, TimeUnit.SECONDS);
            try {
                this.verifyRedelivery(adminClient, retryTopic, auditTopic);
            } finally {
                try {
                    KafkaTestRecords.stopRetryConsumer(this.camelContext.getRouteController(), RETRY_ROUTE_ID);
                } finally {
                    adminClient.deleteTopics(topics).all().get(15, TimeUnit.SECONDS);
                }
            }
        }
    }

    private void verifyRedelivery(AdminClient adminClient, String retryTopic, String auditTopic) throws Exception {
        AtomicReference<Instant> currentInstantReference = new AtomicReference<>(INITIAL_INSTANT);
        Mockito.when(this.clock.instant()).thenAnswer(_ -> currentInstantReference.get());
        Mockito.when(this.clock.getZone()).thenReturn(ZoneOffset.UTC);
        String eventId = UUID.randomUUID().toString();
        CountDownLatch eligibilityStartedCountDownLatch = new CountDownLatch(1);
        AdviceWith.adviceWith(
                this.camelContext,
                WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT,
                adviceWithRouteBuilder -> adviceWithRouteBuilder.weaveAddFirst().process(exchange -> {
                    WebhookRouteMessage webhookRouteMessage = exchange.getMessage().getBody(WebhookRouteMessage.class);
                    if (Objects.equals(eventId, webhookRouteMessage.webhookEvent().getEventId())) {
                        eligibilityStartedCountDownLatch.countDown();
                    }
                })
        );
        AdviceWith.adviceWith(this.camelContext, RETRY_ROUTE_ID, routeBuilder -> routeBuilder.replaceFromWith(KafkaTestRecords.consumerRoute(retryTopic)));
        AdviceWith.adviceWith(
                this.camelContext,
                WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT,
                routeBuilder -> routeBuilder.weaveByToUri("kafka:" + WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC).replace().to("kafka:" + auditTopic)
        );
        this.camelContext.start();
        RouteController routeController = this.camelContext.getRouteController();
        routeController.startRoute(WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT);
        routeController.startRoute(WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT);
        routeController.startRoute(WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT);
        routeController.startRoute(RETRY_ROUTE_ID);
        TEST_RECEIVER.blockResponse(eventId);

        Instant nextEligibleAt = INITIAL_INSTANT.plusSeconds(4_200);
        ByteBuffer payload = ByteBuffer.wrap("{\"interrupted\":true}".getBytes(StandardCharsets.UTF_8));
        WebhookEvent webhookEvent = new WebhookEvent(eventId, "interrupted-eligibility.test", TENANT_ID, ENDPOINT_ID, INITIAL_INSTANT, payload, 1, nextEligibleAt, 1, 2, 0, null);
        RecordMetadata recordMetadata;
        try (KafkaProducer<String, Object> kafkaProducer = KafkaTestRecords.confluentProducer()) {
            recordMetadata = kafkaProducer.send(new ProducerRecord<>(retryTopic, ENDPOINT_ID, webhookEvent)).get(15, TimeUnit.SECONDS);
        }
        TopicPartition topicPartition = new TopicPartition(retryTopic, recordMetadata.partition());
        long recordOffset = recordMetadata.offset();

        Assertions.assertThat(eligibilityStartedCountDownLatch.await(15, TimeUnit.SECONDS)).isTrue();
        Assertions.assertThat(TEST_RECEIVER.count(eventId)).isZero();
        Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, retryTopic, topicPartition)).isLessThanOrEqualTo(recordOffset);
        KafkaTestRecords.stopRetryConsumer(routeController, RETRY_ROUTE_ID);
        Assertions.assertThat(routeController.getRouteStatus(RETRY_ROUTE_ID).isStopped()).isTrue();

        currentInstantReference.set(nextEligibleAt);
        routeController.startRoute(RETRY_ROUTE_ID);
        try {
            TEST_RECEIVER.awaitBlockedResponse();
            Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, retryTopic, topicPartition)).isLessThanOrEqualTo(recordOffset);
        } finally {
            TEST_RECEIVER.releaseResponses();
        }
        KafkaTestRecords.awaitCommit(adminClient, topicPartition, recordOffset);
        Assertions.assertThat(TEST_RECEIVER.count(eventId)).isEqualTo(1);
    }

    private record CapturedRequest(String webhookId) {}

    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    private static final class TestReceiver implements AutoCloseable {

        private final HttpServer httpServer;
        private final ExecutorService executorService;
        private final ConcurrentLinkedQueue<CapturedRequest> capturedRequests = new ConcurrentLinkedQueue<>();
        private volatile CountDownLatch responseCountDownLatch;
        private volatile CountDownLatch responseBlockedCountDownLatch;
        private volatile String blockedEventId;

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
                throw new IllegalStateException("Could not start interrupted-wait receiver", exception);
            }
        }

        String uri() {
            return "http://localhost:" + this.httpServer.getAddress().getPort() + "/webhook";
        }

        void blockResponse(String eventId) {
            this.responseCountDownLatch = new CountDownLatch(1);
            this.responseBlockedCountDownLatch = new CountDownLatch(1);
            this.blockedEventId = eventId;
        }

        void awaitBlockedResponse() throws InterruptedException {
            CountDownLatch responseBlockedCountDownLatch = this.responseBlockedCountDownLatch;
            if (Objects.isNull(responseBlockedCountDownLatch) || !responseBlockedCountDownLatch.await(15, TimeUnit.SECONDS)) {
                throw new AssertionError("Expected a webhook response to remain blocked");
            }
        }

        void releaseResponses() {
            CountDownLatch responseCountDownLatch = this.responseCountDownLatch;
            if (Objects.nonNull(responseCountDownLatch)) {
                responseCountDownLatch.countDown();
            }
        }

        int count(String eventId) {
            return (int) this.capturedRequests.stream().filter(capturedRequest -> Objects.equals(eventId, capturedRequest.webhookId())).count();
        }

        private void handle(HttpExchange httpExchange) throws IOException {
            httpExchange.getRequestBody().readAllBytes();
            String eventId = httpExchange.getRequestHeaders().getFirst("webhook-id");
            this.capturedRequests.add(new CapturedRequest(eventId));
            try (httpExchange) {
                if (Objects.nonNull(eventId) && Objects.equals(eventId, this.blockedEventId)) {
                    this.responseBlockedCountDownLatch.countDown();
                    this.responseCountDownLatch.await(10, TimeUnit.SECONDS);
                }
                httpExchange.sendResponseHeaders(204, -1L);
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
    }
}
