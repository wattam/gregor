package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.WebhookEvent;
import gregor.dto.EndpointLifecycleAction;
import gregor.dto.EndpointLifecycleCommandRequest;
import gregor.dto.EndpointLifecycleInspectionResponse;
import gregor.dto.EndpointLifecycleTransitionResponse;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.repository.EndpointHealthRepository;
import gregor.service.EndpointLifecycleService;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

class EndpointAutomaticDisablementDeliveryIntegrationTests {

    private static final String SOURCE_TOPIC = "webhook-events";
    private static final String TEN_MINUTE_TOPIC = "webhook-events-retry-10m";
    private static final String AUDIT_TOPIC = "persist-delivery-attempt";
    private static final int SHARED_PARTITION = 0;
    private static final Instant DECIDED_AT = DeferralRun.DECIDED_AT;
    private static final Instant ELIGIBLE_AT = DECIDED_AT.plus(Duration.ofMinutes(10));

    // One failure is stored already, so the first delivered attempt reaches both limits.
    @Test
    void disablesAfterAPersistedAttemptThenDefersAndReleasesTheNextEventAfterReEnabling() throws Exception {
        // While a latch is set, every automatic write fails and counts down.
        AtomicReference<CountDownLatch> failedWritesCountDownLatchReference = new AtomicReference<>(new CountDownLatch(10));
        try (DeferralRun deferralRun = new DeferralRun(503, 4, bean -> failLifecycleWrites(bean, failedWritesCountDownLatchReference), new DefaultKafkaClientFactory(), "--gregor.webhook.lifecycle.writes-enabled=true", "--gregor.webhook.circuit-breaker.failure-threshold=2", "--gregor.webhook.automatic-disablement.enabled=true", "--gregor.webhook.automatic-disablement.failure-threshold=2", "--gregor.webhook.automatic-disablement.failure-period=1m")) {
            UUID endpointId = UUID.randomUUID();
            WebhookEvent failingWebhookEvent = DeferralRun.event(endpointId, 0, null);
            WebhookEvent nextWebhookEvent = DeferralRun.event(endpointId, 0, null);
            EndpointHealthKey endpointHealthKey = DeferralRun.endpointHealthKey(failingWebhookEvent);
            Instant firstFailedAt = DECIDED_AT.minus(Duration.ofMinutes(1));
            Assertions.assertThat(deferralRun.application.get(EndpointHealthRepository.class).insertIfAbsent(EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.DEGRADED, firstFailedAt, 1, 0, EndpointHealthFixtures.signals("F", firstFailedAt)))).isTrue();
            deferralRun.start(SOURCE_TOPIC, AUDIT_TOPIC);

            try (KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC); KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(TEN_MINUTE_TOPIC)) {
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, failingWebhookEvent);
                ConsumerRecord<String, Object> auditConsumerRecord = KafkaTestRecords.awaitRecord(auditKafkaConsumer, failingWebhookEvent.getEventId());
                Assertions.assertThat(failedWritesCountDownLatchReference.get().await(20, TimeUnit.SECONDS)).isTrue();
                Assertions.assertThat(deferralRun.committedOffset(auditConsumerRecord)).isLessThanOrEqualTo(auditConsumerRecord.offset());
                Assertions.assertThat(deferralRun.rows().lifecycleRows(endpointHealthKey)).isEmpty();

                failedWritesCountDownLatchReference.set(null);
                deferralRun.awaitCommit(auditConsumerRecord);
                Assertions.assertThat(deferralRun.rows().lifecycleRows(endpointHealthKey)).hasSize(1);
                assertAutomaticallyDisabled(deferralRun, endpointHealthKey);
                Map<String, Object> healthRow = deferralRun.rows().healthRow(endpointHealthKey);

                RecordMetadata nextRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, nextWebhookEvent);
                ConsumerRecord<String, Object> deferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, nextWebhookEvent.getEventId());
                DeferralRun.assertDeferral(deferralConsumerRecord, TEN_MINUTE_TOPIC, nextWebhookEvent, ELIGIBLE_AT);
                deferralRun.awaitCommit(nextRecordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(nextWebhookEvent.getEventId())).isZero();
                // A deferral publishes no attempt, so health has no new signal.
                Assertions.assertThat(deferralRun.publishedCount(AUDIT_TOPIC)).isEqualTo(1L);
                Assertions.assertThat(deferralRun.rows().healthRow(endpointHealthKey)).isEqualTo(healthRow);

                deferralRun.application.get(EndpointLifecycleService.class).apply(endpointHealthKey, EndpointLifecycleAction.RE_ENABLE, new EndpointLifecycleCommandRequest(1L, "alice", "Receiver repaired"));
                deferralRun.webhookTestReceiver.respondWith(_ -> 204);
                deferralRun.currentInstantReference.set(ELIGIBLE_AT);
                deferralRun.start(TEN_MINUTE_TOPIC);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(nextWebhookEvent), 1, "attempt_number, outcome")).containsExactly(Map.of("attempt_number", 1, "outcome", "SUCCEEDED"));
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(nextWebhookEvent.getEventId())).isEqualTo(1);
            }
        }
    }

    private static void assertAutomaticallyDisabled(DeferralRun deferralRun, EndpointHealthKey endpointHealthKey) {
        EndpointLifecycleInspectionResponse endpointLifecycleInspectionResponse = deferralRun.application.get(EndpointLifecycleService.class).inspect(endpointHealthKey);
        Assertions.assertThat(endpointLifecycleInspectionResponse.state()).isEqualTo(EndpointLifecycleState.AUTOMATICALLY_DISABLED);
        Assertions.assertThat(endpointLifecycleInspectionResponse.revision()).isEqualTo(1L);
        EndpointLifecycleTransitionResponse endpointLifecycleTransitionResponse = Objects.requireNonNull(endpointLifecycleInspectionResponse.latestTransition());
        Assertions.assertThat(endpointLifecycleTransitionResponse).isEqualTo(new EndpointLifecycleTransitionResponse(endpointLifecycleTransitionResponse.transitionId(), EndpointLifecycleState.ENABLED, "gregor", EndpointLifecycleActorType.SYSTEM, "Sustained failure: 2 consecutive retained failures. Failure period: 2026-01-01T11:59:00Z to 2026-01-01T12:00:00Z.", DECIDED_AT));
    }

    private static Object failLifecycleWrites(Object bean, AtomicReference<CountDownLatch> failedWritesCountDownLatchReference) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession faultingCqlSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(invocationOnMock -> {
            CountDownLatch failedWritesCountDownLatch = failedWritesCountDownLatchReference.get();
            if (Objects.nonNull(failedWritesCountDownLatch)) {
                failedWritesCountDownLatch.countDown();
                throw new DriverTimeoutException("private driver detail");
            }
            return invocationOnMock.callRealMethod();
        }).when(faultingCqlSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isLifecycleWrite(statement)), Mockito.any());
        return faultingCqlSession;
    }
}
