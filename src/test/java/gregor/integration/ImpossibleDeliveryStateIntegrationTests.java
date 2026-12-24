package gregor.integration;

import gregor.avro.WebhookEvent;
import gregor.route.WebhookRoute;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Import(CassandraTestRows.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ContextConfiguration(initializers = KafkaFixtureBrokerInitializer.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {"gregor.webhook.maximum-attempts=4", "camel.component.kafka.max-poll-interval-ms=4500000"})
class ImpossibleDeliveryStateIntegrationTests {

    private static final int MAXIMUM_ATTEMPTS = 4;
    private static final String TENANT_ID = "00000000-0000-0000-0000-000000000001";
    private static final String PAYLOAD_MARKER = "impossible-state-payload-marker";
    private static final String[] DOWNSTREAM_TOPICS = {
            WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC,
            "webhook-events-retry-1m",
            "webhook-events-retry-10m",
            "webhook-events-retry-1h",
            WebhookRoute.WEBHOOK_EVENT_DEAD_LETTER_TOPIC
    };
    private static final WebhookTestReceiver WEBHOOK_TEST_RECEIVER = WebhookTestReceiver.start(204);

    // JUnit creates one instance per test invocation, so no breaker state is shared.
    private final UUID endpointId = UUID.randomUUID();

    @Autowired
    private ProducerTemplate producerTemplate;
    @Autowired
    private CassandraTestRows cassandraTestRows;

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry dynamicPropertyRegistry) {
        dynamicPropertyRegistry.add("gregor.webhook.receiver-url", WEBHOOK_TEST_RECEIVER::uri);
        dynamicPropertyRegistry.add("gregor.webhook.response-timeout", () -> "5s");
    }

    // Leftover events can block the shared consumer groups or add records to the topics under test.
    @BeforeAll
    static void skipBacklog() throws Exception {
        KafkaTestRecords.skipBacklog();
    }

    @AfterAll
    static void stopReceiver() {
        WEBHOOK_TEST_RECEIVER.close();
    }

    @Test
    void discardsInvalidSourceEnvelopesWithoutDeliveryAndCommitsTheirOffsets() throws Exception {
        List<WebhookEvent> impossibleEvents = List.of(
                this.event("delivery.🚀", 0, 0, 0, null),
                this.event("exhausted-attempt-count.test", MAXIMUM_ATTEMPTS, 0, 0, null),
                this.event("negative-attempt-count.test", -1, 0, 0, null),
                this.event("negative-retry-count.test", 0, -1, 0, null),
                this.event("negative-replay-count.test", 0, 0, -1, null)
        );
        TopicPartition topicPartition = new TopicPartition(WebhookRoute.WEBHOOK_EVENT_TOPIC, 0);
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            Map<TopicPartition, Long> downstreamOffsetsBefore = KafkaTestRecords.endOffsets(adminClient, DOWNSTREAM_TOPICS);
            for (WebhookEvent impossibleWebhookEvent : impossibleEvents) {
                this.assertDiscarded(adminClient, topicPartition, impossibleWebhookEvent);
            }
            Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, DOWNSTREAM_TOPICS)).isEqualTo(downstreamOffsetsBefore);
        }
    }

    @Test
    void discardsMalformedRetryEnvelopesWithoutDeliveryOrDownstreamPublicationAndCommitsOffsets() throws Exception {
        Instant now = Instant.now();
        List<RetryRecord> malformedRetryRecords = List.of(
                new RetryRecord("webhook-events-retry-1m", this.event("retry-exhausted.test", MAXIMUM_ATTEMPTS, 0, 0, now)),
                new RetryRecord("webhook-events-retry-1m", this.event("retry-negative-attempt-count.test", -1, 0, 0, now)),
                new RetryRecord("webhook-events-retry-1m", this.event("retry-negative-retry-count.test", 0, -1, 0, now)),
                new RetryRecord("webhook-events-retry-1m", this.event("retry-negative-replay-count.test", 0, 0, -1, now)),
                new RetryRecord("webhook-events-retry-10m", this.event("retry-null-eligibility.test", 0, 0, 0, null)),
                new RetryRecord("webhook-events-retry-1h", this.event("retry-distant-eligibility.test", 0, 0, 0, now.plus(Duration.ofHours(2))))
        );
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            Map<TopicPartition, Long> expectedDownstreamOffsets = new HashMap<>(KafkaTestRecords.endOffsets(adminClient, DOWNSTREAM_TOPICS));
            for (RetryRecord malformedRetryRecord : malformedRetryRecords) {
                TopicPartition topicPartition = new TopicPartition(malformedRetryRecord.topic(), 0);
                this.assertDiscarded(adminClient, topicPartition, malformedRetryRecord.webhookEvent());
                expectedDownstreamOffsets.compute(topicPartition, (_, offset) -> offset + 1);
            }
            Assertions.assertThat(KafkaTestRecords.endOffsets(adminClient, DOWNSTREAM_TOPICS)).isEqualTo(expectedDownstreamOffsets);
        }
    }

    @Test
    void deliversAnEnvelopeWithAFutureNextEligibleAtWithoutDelayingOrSkippingIt() throws Exception {
        WebhookEvent eligibleLaterWebhookEvent = this.event("next-eligible-at.test", 0, 0, 0, Instant.now().plus(Duration.ofHours(2)));
        Instant sendStartedAt = Instant.now();

        this.producerTemplate.sendBodyAndHeaders("kafka:" + WebhookRoute.WEBHOOK_EVENT_TOPIC, eligibleLaterWebhookEvent, Map.of(KafkaConstants.KEY, eligibleLaterWebhookEvent.getEndpointId(), KafkaConstants.PARTITION_KEY, 0));

        WEBHOOK_TEST_RECEIVER.awaitRequests(eligibleLaterWebhookEvent.getEventId(), 1);
        Assertions.assertThat(Duration.between(sendStartedAt, Instant.now())).isLessThan(Duration.ofSeconds(5));
        Map<String, Object> attemptColumns = this.awaitAttemptRow(eligibleLaterWebhookEvent.getEventId());
        Assertions.assertThat(attemptColumns)
                .containsEntry("attempt_number", 1)
                .containsEntry("outcome", "SUCCEEDED")
                .containsEntry("http_status", 204)
                .containsEntry("retry_count", 0)
                .containsEntry("replay_count", 0)
                .containsEntry("dead_lettered", false);
    }

    @Test
    void deliversAnEnvelopeWhoseRetryCountExceedsItsDeliveryAttemptCountWithTheEnvelopeCounters() throws Exception {
        WebhookEvent aheadOfAttemptsWebhookEvent = this.event("retry-count-ahead.test", 0, 3, 2, null);

        this.producerTemplate.sendBodyAndHeaders("kafka:" + WebhookRoute.WEBHOOK_EVENT_TOPIC, aheadOfAttemptsWebhookEvent, Map.of(KafkaConstants.KEY, aheadOfAttemptsWebhookEvent.getEndpointId(), KafkaConstants.PARTITION_KEY, 0));

        WEBHOOK_TEST_RECEIVER.awaitRequests(aheadOfAttemptsWebhookEvent.getEventId(), 1);
        Map<String, Object> attemptColumns = this.awaitAttemptRow(aheadOfAttemptsWebhookEvent.getEventId());
        Assertions.assertThat(attemptColumns).containsEntry("attempt_number", 1).containsEntry("outcome", "SUCCEEDED").containsEntry("retry_count", 3).containsEntry("replay_count", 2).containsEntry("dead_lettered", false);
    }

    private void assertDiscarded(AdminClient adminClient, TopicPartition topicPartition, WebhookEvent webhookEvent) throws Exception {
        long inputOffset = adminClient.listOffsets(Map.of(topicPartition, OffsetSpec.latest())).partitionResult(topicPartition).get(5, TimeUnit.SECONDS).offset();
        this.producerTemplate.sendBodyAndHeaders("kafka:" + topicPartition.topic(), webhookEvent, Map.of(KafkaConstants.KEY, webhookEvent.getEndpointId(), KafkaConstants.PARTITION_KEY, topicPartition.partition()));
        KafkaTestRecords.awaitCommit(adminClient, topicPartition, inputOffset);
        Assertions.assertThat(WEBHOOK_TEST_RECEIVER.count(webhookEvent.getEventId())).isZero();
        Assertions.assertThat(this.attemptRowCount(webhookEvent.getEventId())).isZero();
    }

    private Map<String, Object> awaitAttemptRow(String eventId) throws InterruptedException {
        return this.cassandraTestRows.awaitAttempts(CassandraTestRows.deliveryKey(UUID.fromString(eventId), this.endpointId), 1, CassandraTestRows.AUDIT_RESULT_COLUMNS).getFirst();
    }

    private int attemptRowCount(String eventId) {
        return this.cassandraTestRows.attemptCount(CassandraTestRows.deliveryKey(UUID.fromString(eventId), this.endpointId));
    }

    private WebhookEvent event(String eventType, int deliveryAttemptCount, int retryCount, int replayCount, Instant nextEligibleAt) {
        return new WebhookEvent(
                UUID.randomUUID().toString(),
                eventType,
                TENANT_ID,
                this.endpointId.toString(),
                Instant.now(),
                ByteBuffer.wrap(("{\"private\":\"" + PAYLOAD_MARKER + "\"}").getBytes(StandardCharsets.UTF_8)),
                retryCount,
                nextEligibleAt,
                deliveryAttemptCount,
                replayCount,
                0,
                null
        );
    }

    private record RetryRecord(String topic, WebhookEvent webhookEvent) {}
}
