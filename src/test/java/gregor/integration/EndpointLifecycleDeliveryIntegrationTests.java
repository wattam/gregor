package gregor.integration;

import gregor.dto.DeliveryKey;
import gregor.dto.EndpointLifecycleAction;
import gregor.dto.EndpointLifecycleCommandRequest;
import gregor.dto.EventIngestRequest;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleState;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.route.WebhookRoute;
import gregor.service.EndpointLifecycleService;
import gregor.service.ReplayRelayService;
import gregor.service.WebhookService;
import org.apache.camel.CamelContext;
import org.apache.camel.spi.RouteController;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

class EndpointLifecycleDeliveryIntegrationTests {

    private static final String SOURCE_TOPIC = "webhook-events";
    private static final String RETRY_TOPIC = "webhook-events-retry-1m";
    private static final String AUDIT_TOPIC = "persist-delivery-attempt";
    private static final String DEAD_LETTER_TOPIC = "webhook-events-dead-letter";
    private static final String ATTEMPT_COLUMNS = "attempt_number, replay_count, outcome";
    private static final Map<String, Object> FIRST_ATTEMPT_COLUMN_VALUES = Map.of("attempt_number", 1, "replay_count", 0, "outcome", "RETRYABLE_FAILURE");
    private static final Map<String, Object> RETRY_ATTEMPT_COLUMN_VALUES = Map.of("attempt_number", 2, "replay_count", 0, "outcome", "RETRYABLE_FAILURE");
    private static final Map<String, Object> REPLAY_ATTEMPT_COLUMN_VALUES = Map.of("attempt_number", 3, "replay_count", 1, "outcome", "SUCCEEDED");

    @Test
    void deliversRetriesAndReplaysAnEventForAManuallyDisabledEndpoint() throws Exception {
        EndpointHealthKey endpointHealthKey = new EndpointHealthKey(UUID.randomUUID(), UUID.randomUUID());
        Instant deliveryStart = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        AtomicReference<Instant> currentInstantAtomicReference = new AtomicReference<>(deliveryStart);
        Clock clock = Mockito.mock(Clock.class);
        Mockito.when(clock.instant()).thenAnswer(_ -> currentInstantAtomicReference.get());
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); WebhookTestReceiver webhookTestReceiver = WebhookTestReceiver.start(503); AdminClient adminClient = KafkaTestRecords.adminClient(); LiveReplayApplication liveReplayApplication = new LiveReplayApplication("30d", clock, bean -> bean, replayTestStore.option(), "--spring.kafka.admin.auto-create=true", "--gregor.webhook.lifecycle.writes-enabled=true", "--gregor.webhook.maximum-attempts=2", "--gregor.webhook.tenant-id=" + endpointHealthKey.tenantId(), "--gregor.webhook.endpoint-id=" + endpointHealthKey.endpointId(), "--gregor.webhook.receiver-url=" + webhookTestReceiver.uri())) {
            Map<TopicPartition, Long> initialOffsets = KafkaTestRecords.endOffsets(adminClient, DeadLetterTestRecords.APPLICATION_TOPICS.toArray(String[]::new));
            String groupPrefix = "it-lifecycle-" + UUID.randomUUID() + "-";
            RouteController routeController = startRoutes(liveReplayApplication, groupPrefix, initialOffsets);
            Assertions.assertThat(liveReplayApplication.get(EndpointLifecycleService.class).apply(endpointHealthKey, EndpointLifecycleAction.DISABLE, new EndpointLifecycleCommandRequest(0L, "alice", "Receiver maintenance")).state()).isEqualTo(EndpointLifecycleState.MANUALLY_DISABLED);
            List<Map<String, Object>> lifecycleRows = liveReplayApplication.rows().lifecycleRows(endpointHealthKey);

            UUID eventId = liveReplayApplication.get(WebhookService.class).ingestEvent(new EventIngestRequest("lifecycle.test", new ObjectMapper().readTree("{}")));
            DeliveryKey deliveryKey = new DeliveryKey(endpointHealthKey.tenantId(), eventId, endpointHealthKey.endpointId());
            webhookTestReceiver.awaitRequests(eventId.toString(), 1);
            Assertions.assertThat(liveReplayApplication.rows().awaitAttempts(deliveryKey, 1, ATTEMPT_COLUMNS)).containsExactly(FIRST_ATTEMPT_COLUMN_VALUES);

            currentInstantAtomicReference.set(deliveryStart.plus(1L, ChronoUnit.MINUTES));
            routeController.startRoute(KafkaTestRecords.consumerRoute(RETRY_TOPIC));
            webhookTestReceiver.awaitRequests(eventId.toString(), 2);
            Assertions.assertThat(liveReplayApplication.rows().awaitAttempts(deliveryKey, 2, ATTEMPT_COLUMNS)).containsExactly(FIRST_ATTEMPT_COLUMN_VALUES, RETRY_ATTEMPT_COLUMN_VALUES);

            DeadLetterOccurrence deadLetterOccurrence = awaitOccurrence(liveReplayApplication, adminClient, groupPrefix, initialOffsets, deliveryKey);
            webhookTestReceiver.respondWith(_ -> 204);
            Assertions.assertThat(liveReplayApplication.post(deadLetterOccurrence.occurrenceId()).getStatus()).isEqualTo(202);
            liveReplayApplication.get(ReplayRelayService.class).relayPending();
            webhookTestReceiver.awaitRequests(eventId.toString(), 3);
            Assertions.assertThat(liveReplayApplication.rows().awaitAttempts(deliveryKey, 3, ATTEMPT_COLUMNS)).containsExactly(FIRST_ATTEMPT_COLUMN_VALUES, RETRY_ATTEMPT_COLUMN_VALUES, REPLAY_ATTEMPT_COLUMN_VALUES);

            Assertions.assertThat(webhookTestReceiver.count(eventId.toString())).isEqualTo(3);
            Assertions.assertThat(lifecycleRows).hasSize(1);
            Assertions.assertThat(liveReplayApplication.rows().lifecycleRows(endpointHealthKey)).isEqualTo(lifecycleRows);
        }
    }

    private static RouteController startRoutes(LiveReplayApplication liveReplayApplication, String groupPrefix, Map<TopicPartition, Long> initialOffsets) throws Exception {
        CamelContext camelContext = liveReplayApplication.get(CamelContext.class);
        KafkaTestRecords.isolateConsumerGroups(camelContext, groupPrefix, initialOffsets);
        RouteController routeController = camelContext.getRouteController();
        for (String routeId : List.of(WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT, WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT, WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT)) {
            routeController.startRoute(routeId);
        }
        for (String topic : List.of(SOURCE_TOPIC, AUDIT_TOPIC, DEAD_LETTER_TOPIC)) {
            routeController.startRoute(KafkaTestRecords.consumerRoute(topic));
        }
        return routeController;
    }

    // The offset commits after the occurrence is stored.
    private static DeadLetterOccurrence awaitOccurrence(LiveReplayApplication liveReplayApplication, AdminClient adminClient, String groupPrefix, Map<TopicPartition, Long> initialOffsets, DeliveryKey deliveryKey) throws Exception {
        try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(KafkaTestRecords.forTopic(initialOffsets, DEAD_LETTER_TOPIC))) {
            ConsumerRecord<String, Object> consumerRecord = KafkaTestRecords.awaitRecord(kafkaConsumer, deliveryKey.eventId().toString());
            KafkaTestRecords.awaitCommit(adminClient, groupPrefix + DEAD_LETTER_TOPIC, consumerRecord);
        }
        return liveReplayApplication.get(DeadLetterOccurrenceRepository.class).findByDeliveryKeyAndReplayCount(deliveryKey, 0).orElseThrow();
    }
}
