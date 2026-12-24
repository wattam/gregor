package gregor.integration;

import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEvent;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.route.WebhookRoute;
import org.apache.commons.lang3.Strings;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.servlet.mvc.method.RequestMappingInfo;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Import(CassandraTestRows.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ContextConfiguration(initializers = LiveInfrastructureInitializer.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "gregor.webhook.maximum-attempts=1")
class MaximumAttemptsOneIntegrationTests {

    private static final String DEAD_LETTER_TOPIC = "webhook-events-dead-letter";
    private static final UUID ENDPOINT_ID = UUID.randomUUID();
    private static final WebhookTestReceiver WEBHOOK_TEST_RECEIVER = WebhookTestReceiver.start(503);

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
        dynamicPropertyRegistry.add("gregor.webhook.tenant-id", CassandraTestRows.TENANT_ID::toString);
        dynamicPropertyRegistry.add("gregor.webhook.endpoint-id", ENDPOINT_ID::toString);
        dynamicPropertyRegistry.add("gregor.webhook.receiver-url", WEBHOOK_TEST_RECEIVER::uri);
        dynamicPropertyRegistry.add("gregor.webhook.response-timeout", () -> "5s");
        dynamicPropertyRegistry.add("gregor.webhook.signing-secret", () -> "whsec_MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=");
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
                Assertions.assertThat(WEBHOOK_TEST_RECEIVER.count(eventId)).isEqualTo(1);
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
                DeadLetterOccurrence deadLetterOccurrence = this.deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventUuid, ENDPOINT_ID), 0).orElseThrow();
                Assertions.assertThat(deadLetterOccurrence.occurrenceId()).isNotNull().isNotEqualTo(eventUuid);
                Assertions.assertThat(deadLetterOccurrence.deadLetteredAt()).isEqualTo(Instant.ofEpochMilli(deadLetterConsumerRecord.timestamp()));
                Assertions.assertThat(deadLetterOccurrence.replayCountersValid()).isTrue();
                Assertions.assertThat(this.webhookEnvelopeCodec.decode(deadLetterOccurrence.storedWebhookEnvelope())).isEqualTo(deadLetterConsumerRecord.value());
            }
        }
    }

    @Test
    void exposesOnlyTheIngestReplayEndpointHealthAndMockReceiverHttpEndpoints() {
        List<RequestMappingInfo> requestMappingInfos = this.requestMappingHandlerMapping
                .getHandlerMethods()
                .entrySet()
                .stream()
                .filter(entry -> Strings.CS.startsWith(entry.getValue().getBeanType().getPackageName(), "gregor."))
                .map(Map.Entry::getKey)
                .toList();
        Assertions.assertThat(requestMappingInfos)
                .extracting(requestMappingInfo -> Assertions.tuple(requestMappingInfo.getPatternValues(), requestMappingInfo.getMethodsCondition().getMethods()))
                .containsExactlyInAnyOrder(
                        Assertions.tuple(Set.of("/api/events"), Set.of(RequestMethod.POST)),
                        Assertions.tuple(Set.of("/api/dead-letter-occurrences/{occurrenceId}/replay"), Set.of(RequestMethod.POST)),
                        Assertions.tuple(Set.of("/api/endpoint-health"), Set.of(RequestMethod.GET)),
                        Assertions.tuple(Set.of("/api/endpoint-health/{tenantId}/{endpointId}"), Set.of(RequestMethod.GET)),
                        Assertions.tuple(Set.of("/api/mocked-webhook-receiver"), Set.of(RequestMethod.POST))
                );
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
        return this.cassandraTestRows.awaitAttempts(CassandraTestRows.deliveryKey(UUID.fromString(eventId), ENDPOINT_ID), 1, CassandraTestRows.AUDIT_RESULT_COLUMNS).getFirst();
    }
}
