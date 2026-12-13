package gregor.integration;

import gregor.avro.WebhookEvent;
import gregor.dto.WebhookRouteMessage;
import gregor.route.WebhookRoute;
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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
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
    private static final String RETRY_ROUTE_ID = KafkaTestRecords.consumerRoute("webhook-events-retry-1m");
    private static final WebhookTestReceiver WEBHOOK_TEST_RECEIVER = WebhookTestReceiver.start(204);

    @Autowired
    private CamelContext camelContext;
    @MockitoSpyBean
    private Clock clock;

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry dynamicPropertyRegistry) {
        dynamicPropertyRegistry.add("gregor.webhook.receiver-url", WEBHOOK_TEST_RECEIVER::uri);
        dynamicPropertyRegistry.add("gregor.webhook.response-timeout", () -> "15s");
    }

    @AfterAll
    static void stopReceiver() {
        WEBHOOK_TEST_RECEIVER.close();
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
        AdviceWith.adviceWith(this.camelContext, WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT, routeBuilder -> routeBuilder.weaveByToUri("kafka:" + WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC).replace().to("kafka:" + auditTopic));
        this.camelContext.start();
        RouteController routeController = this.camelContext.getRouteController();
        routeController.startRoute(WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT);
        routeController.startRoute(WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT);
        routeController.startRoute(WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT);
        routeController.startRoute(RETRY_ROUTE_ID);
        CountDownLatch responseBlockedCountDownLatch = new CountDownLatch(1);
        CountDownLatch responseReleasedCountDownLatch = new CountDownLatch(1);
        WEBHOOK_TEST_RECEIVER.respondWith(webhookId -> {
            if (Objects.equals(webhookId, eventId)) {
                responseBlockedCountDownLatch.countDown();
                responseReleasedCountDownLatch.await(10, TimeUnit.SECONDS);
            }
            return 204;
        });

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
        Assertions.assertThat(WEBHOOK_TEST_RECEIVER.count(eventId)).isZero();
        Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, retryTopic, topicPartition)).isLessThanOrEqualTo(recordOffset);
        KafkaTestRecords.stopRetryConsumer(routeController, RETRY_ROUTE_ID);
        Assertions.assertThat(routeController.getRouteStatus(RETRY_ROUTE_ID).isStopped()).isTrue();

        currentInstantReference.set(nextEligibleAt);
        routeController.startRoute(RETRY_ROUTE_ID);
        try {
            Assertions.assertThat(responseBlockedCountDownLatch.await(15, TimeUnit.SECONDS)).isTrue();
            Assertions.assertThat(KafkaTestRecords.committedOffset(adminClient, retryTopic, topicPartition)).isLessThanOrEqualTo(recordOffset);
        } finally {
            responseReleasedCountDownLatch.countDown();
        }
        KafkaTestRecords.awaitCommit(adminClient, topicPartition, recordOffset);
        Assertions.assertThat(WEBHOOK_TEST_RECEIVER.count(eventId)).isEqualTo(1);
    }
}
