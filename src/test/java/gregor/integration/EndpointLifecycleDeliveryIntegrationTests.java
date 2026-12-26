package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.WebhookEvent;
import gregor.dto.EndpointLifecycleAction;
import gregor.dto.EndpointLifecycleCommandRequest;
import gregor.dto.WebhookRouteMessage;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.EndpointLifecycleRepository;
import gregor.service.EndpointLifecycleService;
import gregor.service.ReplayRelayService;
import gregor.service.WebhookService;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

class EndpointLifecycleDeliveryIntegrationTests {

    private static final String SOURCE_TOPIC = "webhook-events";
    private static final String ONE_MINUTE_TOPIC = "webhook-events-retry-1m";
    private static final String TEN_MINUTE_TOPIC = "webhook-events-retry-10m";
    private static final String ONE_HOUR_TOPIC = "webhook-events-retry-1h";
    private static final String AUDIT_TOPIC = "persist-delivery-attempt";
    private static final String DEAD_LETTER_TOPIC = "webhook-events-dead-letter";
    private static final String COUNTER_NAME = "gregor.webhook.delivery.deferrals";
    private static final String WRITES_ENABLED = "--gregor.webhook.lifecycle.writes-enabled=true";
    private static final String WRITES_DISABLED = "--gregor.webhook.lifecycle.writes-enabled=false";
    private static final int SHARED_PARTITION = 0;
    private static final Instant DECIDED_AT = DeferralRun.DECIDED_AT;
    private static final Instant FIRST_ELIGIBLE_AT = DECIDED_AT.plus(Duration.ofMinutes(10));
    private static final Instant SECOND_ELIGIBLE_AT = DECIDED_AT.plus(Duration.ofMinutes(20));

    // Both tenants use one endpoint ID. It is the record key, so both deferrals share a partition and are consumed in order.
    @Test
    void keepsWaitingDeferralsAcrossARestartAndReleasesOnlyTheReEnabledEndpoint() throws Exception {
        BlockingQueue<WebhookEvent> awaitedWebhookEvents = new LinkedBlockingQueue<>();
        // The shorter shutdown timeout interrupts the eligibility wait after one second.
        try (DeferralRun deferralRun = new DeferralRun(204, 4, bean -> observeEligibilityWait(bean, awaitedWebhookEvents), new DefaultKafkaClientFactory(), WRITES_ENABLED, "--camel.main.shutdown-timeout=1")) {
            UUID endpointId = UUID.randomUUID();
            WebhookEvent disabledWebhookEvent = WebhookEvent.newBuilder(DeferralRun.event(endpointId, 0, null)).setTenantId(UUID.randomUUID().toString()).build();
            WebhookEvent reEnabledWebhookEvent = DeferralRun.event(endpointId, 0, null);
            applyCommand(deferralRun, disabledWebhookEvent, EndpointLifecycleAction.DISABLE, 0L);
            applyCommand(deferralRun, reEnabledWebhookEvent, EndpointLifecycleAction.DISABLE, 0L);
            deferralRun.start(SOURCE_TOPIC, AUDIT_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(TEN_MINUTE_TOPIC)) {
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, disabledWebhookEvent);
                ConsumerRecord<String, Object> disabledConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, disabledWebhookEvent.getEventId());
                DeferralRun.assertDeferral(disabledConsumerRecord, TEN_MINUTE_TOPIC, disabledWebhookEvent, FIRST_ELIGIBLE_AT);
                RecordMetadata reEnabledRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, reEnabledWebhookEvent);
                ConsumerRecord<String, Object> reEnabledConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, reEnabledWebhookEvent.getEventId());
                DeferralRun.assertDeferral(reEnabledConsumerRecord, TEN_MINUTE_TOPIC, reEnabledWebhookEvent, FIRST_ELIGIBLE_AT);
                Assertions.assertThat(reEnabledConsumerRecord.partition()).isEqualTo(disabledConsumerRecord.partition());
                Assertions.assertThat(reEnabledConsumerRecord.offset()).isGreaterThan(disabledConsumerRecord.offset());
                deferralRun.awaitCommit(reEnabledRecordMetadata);

                deferralRun.start(TEN_MINUTE_TOPIC);
                Assertions.assertThat(awaitedWebhookEvents.poll(15, TimeUnit.SECONDS)).isEqualTo(disabledConsumerRecord.value());
                // The first record blocks the partition, so this offset shows that neither record is committed.
                Assertions.assertThat(deferralRun.committedOffset(disabledConsumerRecord)).isLessThanOrEqualTo(disabledConsumerRecord.offset());

                deferralRun.restart();
                Assertions.assertThat(deferralRun.committedOffset(disabledConsumerRecord)).isLessThanOrEqualTo(disabledConsumerRecord.offset());
                // The remaining assertions apply only to the restarted application.
                awaitedWebhookEvents.clear();
                for (WebhookEvent webhookEvent : new WebhookEvent[]{disabledWebhookEvent, reEnabledWebhookEvent}) {
                    Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isZero();
                }
                applyCommand(deferralRun, reEnabledWebhookEvent, EndpointLifecycleAction.RE_ENABLE, 1L);

                deferralRun.currentInstantReference.set(FIRST_ELIGIBLE_AT);
                deferralRun.start(SOURCE_TOPIC, AUDIT_TOPIC, TEN_MINUTE_TOPIC);
                Assertions.assertThat(awaitedWebhookEvents.poll(15, TimeUnit.SECONDS)).isEqualTo(disabledConsumerRecord.value());
                Assertions.assertThat(awaitedWebhookEvents.poll(15, TimeUnit.SECONDS)).isEqualTo(reEnabledConsumerRecord.value());
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, disabledWebhookEvent.getEventId()), TEN_MINUTE_TOPIC, disabledWebhookEvent, SECOND_ELIGIBLE_AT);
                deferralRun.awaitCommit(reEnabledConsumerRecord);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(disabledWebhookEvent.getEventId())).isZero();
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(reEnabledWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(reEnabledWebhookEvent), 1, "attempt_number, retry_count, outcome")).containsExactly(Map.of("attempt_number", 1, "retry_count", 0, "outcome", "SUCCEEDED"));
                // Only the delivered event is audited.
                Assertions.assertThat(deferralRun.publishedCount(AUDIT_TOPIC)).isEqualTo(1L);
            }
        }
    }

    @Test
    void defersTheLastPermittedAttemptAndALaterReplayWithoutUsingRetryBudget() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(503, 4, WRITES_ENABLED)) {
            // Dead-letter retention starts at the Kafka record timestamp, so the clock starts at the current time.
            Instant startedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            Instant releasedAt = startedAt.plus(Duration.ofMinutes(20));
            Instant replayEligibleAt = startedAt.plus(Duration.ofMinutes(30));
            deferralRun.currentInstantReference.set(startedAt);
            WebhookEvent webhookEvent = DeferralRun.event(UUID.randomUUID(), 3, startedAt);
            applyCommand(deferralRun, webhookEvent, EndpointLifecycleAction.DISABLE, 0L);

            try (KafkaConsumer<String, Object> tenMinuteKafkaConsumer = deferralRun.consumer(TEN_MINUTE_TOPIC); KafkaConsumer<String, Object> oneMinuteKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC); KafkaConsumer<String, Object> deadLetterKafkaConsumer = deferralRun.consumer(DEAD_LETTER_TOPIC)) {
                deferralRun.start(ONE_HOUR_TOPIC);
                RecordMetadata inputRecordMetadata = deferralRun.send(ONE_HOUR_TOPIC, SHARED_PARTITION, webhookEvent);
                ConsumerRecord<String, Object> deferralConsumerRecord = KafkaTestRecords.awaitRecord(tenMinuteKafkaConsumer, webhookEvent.getEventId());
                DeferralRun.assertDeferral(deferralConsumerRecord, TEN_MINUTE_TOPIC, webhookEvent, startedAt.plus(Duration.ofMinutes(10)));
                deferralRun.awaitCommit(inputRecordMetadata);
                deferralConsumerRecord = deferralRun.consumeAt(startedAt.plus(Duration.ofMinutes(10)), deferralConsumerRecord, tenMinuteKafkaConsumer);
                DeferralRun.assertDeferral(deferralConsumerRecord, TEN_MINUTE_TOPIC, webhookEvent, releasedAt);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isZero();
                // Attempt rows and health signals come only from audit records.
                Assertions.assertThat(deferralRun.publishedCount(AUDIT_TOPIC)).isZero();
                Assertions.assertThat(deferralRun.publishedCount(DEAD_LETTER_TOPIC)).isZero();

                applyCommand(deferralRun, webhookEvent, EndpointLifecycleAction.RE_ENABLE, 1L);
                deferralRun.currentInstantReference.set(releasedAt);
                deferralRun.start(TEN_MINUTE_TOPIC, AUDIT_TOPIC, DEAD_LETTER_TOPIC);
                ConsumerRecord<String, Object> deadLetterConsumerRecord = KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, webhookEvent.getEventId());
                WebhookEvent deadLetterWebhookEvent = (WebhookEvent) deadLetterConsumerRecord.value();
                Assertions.assertThat(deadLetterWebhookEvent.getDeliveryAttemptCount()).isEqualTo(4);
                Assertions.assertThat(deadLetterWebhookEvent.getRetryCount()).isEqualTo(3);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(webhookEvent), 1, "attempt_number, retry_count, dead_lettered")).containsExactly(Map.of("attempt_number", 4, "retry_count", 3, "dead_lettered", true));
                deferralRun.awaitCommit(deferralConsumerRecord);
                // A waiting consumer does not recalculate its delay until it restarts.
                deferralRun.stop(TEN_MINUTE_TOPIC);

                applyCommand(deferralRun, webhookEvent, EndpointLifecycleAction.DISABLE, 2L);
                // The offset commits after the occurrence is stored.
                deferralRun.awaitCommit(deadLetterConsumerRecord);
                DeadLetterOccurrence deadLetterOccurrence = deferralRun.application.get(DeadLetterOccurrenceRepository.class).findByDeliveryKeyAndReplayCount(DeferralRun.deliveryKey(webhookEvent), 0).orElseThrow();
                MockHttpServletResponse mockHttpServletResponse = deferralRun.application.post(deadLetterOccurrence.occurrenceId());
                Assertions.assertThat(mockHttpServletResponse.getStatus()).isEqualTo(202);
                String replayCommandId = new ObjectMapper().readTree(mockHttpServletResponse.getContentAsString()).get("replayCommandId").asString();
                deferralRun.application.get(ReplayRelayService.class).relayPending();
                deferralRun.start(SOURCE_TOPIC);
                WebhookEvent replayedWebhookEvent = WebhookEvent.newBuilder(webhookEvent).setRetryCount(0).setDeliveryAttemptCount(4).setReplayCount(1).setGenerationStartAttemptCount(4).setReplayCommandId(replayCommandId).build();
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(tenMinuteKafkaConsumer, webhookEvent.getEventId()), TEN_MINUTE_TOPIC, replayedWebhookEvent, replayEligibleAt);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);

                applyCommand(deferralRun, webhookEvent, EndpointLifecycleAction.RE_ENABLE, 3L);
                deferralRun.currentInstantReference.set(replayEligibleAt);
                deferralRun.start(TEN_MINUTE_TOPIC);
                // The first failure of the generation schedules the first retry tier, so the full budget is available.
                WebhookEvent expectedRetryWebhookEvent = WebhookEvent.newBuilder(replayedWebhookEvent).setDeliveryAttemptCount(5).setRetryCount(1).build();
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(oneMinuteKafkaConsumer, webhookEvent.getEventId()), ONE_MINUTE_TOPIC, expectedRetryWebhookEvent, replayEligibleAt.plus(Duration.ofMinutes(1)));
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(2);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(webhookEvent), 2, "attempt_number, replay_count, dead_lettered")).containsExactly(Map.of("attempt_number", 4, "replay_count", 0, "dead_lettered", true), Map.of("attempt_number", 5, "replay_count", 1, "dead_lettered", false));
            }
        }
    }

    @Test
    void auditsAnInFlightRetryAndDefersItsSuccessorAfterDisablement() throws Exception {
        CountDownLatch requestReceivedCountDownLatch = new CountDownLatch(1);
        CountDownLatch responseReleasedCountDownLatch = new CountDownLatch(1);
        try (DeferralRun deferralRun = new DeferralRun(503, 4, WRITES_ENABLED, "--gregor.webhook.response-timeout=15s")) {
            deferralRun.webhookTestReceiver.respondWith(_ -> {
                requestReceivedCountDownLatch.countDown();
                responseReleasedCountDownLatch.await(10, TimeUnit.SECONDS);
                return 503;
            });
            WebhookEvent webhookEvent = DeferralRun.event(UUID.randomUUID(), 1, DECIDED_AT);
            deferralRun.start(ONE_MINUTE_TOPIC, AUDIT_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(TEN_MINUTE_TOPIC)) {
                deferralRun.send(ONE_MINUTE_TOPIC, SHARED_PARTITION, webhookEvent);
                try {
                    Assertions.assertThat(requestReceivedCountDownLatch.await(15, TimeUnit.SECONDS)).isTrue();
                    applyCommand(deferralRun, webhookEvent, EndpointLifecycleAction.DISABLE, 0L);
                } finally {
                    responseReleasedCountDownLatch.countDown();
                }

                WebhookEvent successorWebhookEvent = WebhookEvent.newBuilder(webhookEvent).setDeliveryAttemptCount(2).setRetryCount(2).build();
                ConsumerRecord<String, Object> successorConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId());
                DeferralRun.assertDeferral(successorConsumerRecord, TEN_MINUTE_TOPIC, successorWebhookEvent, FIRST_ELIGIBLE_AT);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(webhookEvent), 1, "attempt_number, retry_count, outcome")).containsExactly(Map.of("attempt_number", 2, "retry_count", 1, "outcome", "RETRYABLE_FAILURE"));

                DeferralRun.assertDeferral(deferralRun.consumeAt(FIRST_ELIGIBLE_AT, successorConsumerRecord, retryKafkaConsumer), TEN_MINUTE_TOPIC, successorWebhookEvent, SECOND_ELIGIBLE_AT);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.publishedCount(AUDIT_TOPIC)).isEqualTo(1L);
                assertDeferralCount(deferralRun, TEN_MINUTE_TOPIC, "ENDPOINT_DISABLED", 1.0D);
            }
        }
    }

    @Test
    void defersAnAutomaticallyDisabledEndpointWithWritesOffWhileAnotherEndpointContinuesOnTheSamePartitions() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(204, 4, WRITES_DISABLED)) {
            WebhookEvent disabledWebhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            UUID enabledEndpointId = UUID.randomUUID();
            WebhookEvent enabledWebhookEvent = DeferralRun.event(enabledEndpointId, 0, null);
            WebhookEvent enabledRetryWebhookEvent = DeferralRun.event(enabledEndpointId, 2, FIRST_ELIGIBLE_AT);
            store(deferralRun, disabledWebhookEvent, EndpointLifecycleState.ENABLED, EndpointLifecycleState.AUTOMATICALLY_DISABLED);
            deferralRun.start(SOURCE_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(TEN_MINUTE_TOPIC)) {
                RecordMetadata disabledRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, disabledWebhookEvent);
                RecordMetadata enabledRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, enabledWebhookEvent);
                Assertions.assertThat(enabledRecordMetadata.offset()).isGreaterThan(disabledRecordMetadata.offset());
                ConsumerRecord<String, Object> deferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, disabledWebhookEvent.getEventId());
                DeferralRun.assertDeferral(deferralConsumerRecord, TEN_MINUTE_TOPIC, disabledWebhookEvent, FIRST_ELIGIBLE_AT);
                deferralRun.awaitCommit(enabledRecordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(enabledWebhookEvent.getEventId())).isEqualTo(1);

                RecordMetadata enabledRetryRecordMetadata = deferralRun.send(TEN_MINUTE_TOPIC, deferralConsumerRecord.partition(), enabledRetryWebhookEvent);
                Assertions.assertThat(enabledRetryRecordMetadata.offset()).isGreaterThan(deferralConsumerRecord.offset());
                deferralRun.currentInstantReference.set(FIRST_ELIGIBLE_AT);
                deferralRun.start(TEN_MINUTE_TOPIC);
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, disabledWebhookEvent.getEventId()), TEN_MINUTE_TOPIC, disabledWebhookEvent, SECOND_ELIGIBLE_AT);
                deferralRun.awaitCommit(enabledRetryRecordMetadata);
                // The deferred event is waiting again, and a graceful shutdown would wait for it.
                deferralRun.stop(TEN_MINUTE_TOPIC);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(enabledRetryWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(disabledWebhookEvent.getEventId())).isZero();
                assertDeferralCount(deferralRun, TEN_MINUTE_TOPIC, "ENDPOINT_DISABLED", 2.0D);
            }
        }
    }

    // One application start serves the invalid row and the failed read. Each uses its own endpoint.
    @Test
    void defersWhileLifecycleStateIsUnconfirmedAndDeliversOnceItIsReadable() throws Exception {
        AtomicBoolean lifecycleReadsFail = new AtomicBoolean();
        try (DeferralRun deferralRun = new DeferralRun(204, 4, bean -> failLifecycleReads(bean, lifecycleReadsFail), new DefaultKafkaClientFactory())) {
            WebhookEvent invalidRowWebhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            WebhookEvent failedReadWebhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            Instant eligibleAt = DECIDED_AT.plus(Duration.ofMinutes(1));
            store(deferralRun, invalidRowWebhookEvent, EndpointLifecycleState.MANUALLY_DISABLED, EndpointLifecycleState.ENABLED);
            deferralRun.rows().mutateLifecycle(DeferralRun.endpointHealthKey(invalidRowWebhookEvent), 1L, "actor_type = 'UNKNOWN'");
            deferralRun.start(SOURCE_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC)) {
                RecordMetadata invalidRowRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, invalidRowWebhookEvent);
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, invalidRowWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, invalidRowWebhookEvent, eligibleAt);
                deferralRun.awaitCommit(invalidRowRecordMetadata);

                lifecycleReadsFail.set(true);
                RecordMetadata failedReadRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, failedReadWebhookEvent);
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, failedReadWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, failedReadWebhookEvent, eligibleAt);
                deferralRun.awaitCommit(failedReadRecordMetadata);
                assertDeferralCount(deferralRun, ONE_MINUTE_TOPIC, "LIFECYCLE_UNCONFIRMED", 2.0D);
                for (WebhookEvent webhookEvent : new WebhookEvent[]{invalidRowWebhookEvent, failedReadWebhookEvent}) {
                    Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isZero();
                }

                lifecycleReadsFail.set(false);
                deferralRun.rows().mutateLifecycle(DeferralRun.endpointHealthKey(invalidRowWebhookEvent), 1L, "actor_type = 'OPERATOR'");
                deferralRun.currentInstantReference.set(eligibleAt);
                deferralRun.start(ONE_MINUTE_TOPIC, AUDIT_TOPIC);
                for (WebhookEvent webhookEvent : new WebhookEvent[]{invalidRowWebhookEvent, failedReadWebhookEvent}) {
                    Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(webhookEvent), 1, "attempt_number, retry_count, outcome")).containsExactly(Map.of("attempt_number", 1, "retry_count", 0, "outcome", "SUCCEEDED"));
                    Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);
                }
            }
        }
    }

    private static void applyCommand(DeferralRun deferralRun, WebhookEvent webhookEvent, EndpointLifecycleAction endpointLifecycleAction, long expectedRevision) {
        Assertions.assertThat(deferralRun.application.get(EndpointLifecycleService.class).apply(DeferralRun.endpointHealthKey(webhookEvent), endpointLifecycleAction, new EndpointLifecycleCommandRequest(expectedRevision, "alice", "Receiver maintenance")).revision()).isEqualTo(expectedRevision + 1L);
    }

    private static void store(DeferralRun deferralRun, WebhookEvent webhookEvent, EndpointLifecycleState fromEndpointLifecycleState, EndpointLifecycleState toEndpointLifecycleState) {
        EndpointLifecycleTransition endpointLifecycleTransition = EndpointLifecycleTransitionFixtures.transition(DeferralRun.endpointHealthKey(webhookEvent), 1L, UUID.randomUUID(), fromEndpointLifecycleState, toEndpointLifecycleState);
        Assertions.assertThat(deferralRun.application.get(EndpointLifecycleRepository.class).insertIfAbsent(endpointLifecycleTransition)).isTrue();
    }

    private static void assertDeferralCount(DeferralRun deferralRun, String topic, String reason, double expectedCount) {
        Assertions.assertThat(deferralRun.application.get(MeterRegistry.class).get(COUNTER_NAME).tags("topic", topic, "reason", reason).counter().count()).isEqualTo(expectedCount);
    }

    private static Object observeEligibilityWait(Object bean, BlockingQueue<WebhookEvent> awaitedWebhookEvents) {
        if (!(bean instanceof WebhookService webhookService)) {
            return bean;
        }
        WebhookService observedWebhookService = Mockito.spy(webhookService);
        Mockito.doAnswer(invocationOnMock -> {
            awaitedWebhookEvents.add(invocationOnMock.getArgument(0, WebhookRouteMessage.class).webhookEvent());
            return invocationOnMock.callRealMethod();
        }).when(observedWebhookService).awaitEligibility(Mockito.any());
        return observedWebhookService;
    }

    private static Object failLifecycleReads(Object bean, AtomicBoolean lifecycleReadsFail) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession faultingCqlSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(invocationOnMock -> {
            if (lifecycleReadsFail.get()) {
                throw new DriverTimeoutException("private driver detail");
            }
            return invocationOnMock.callRealMethod();
        }).when(faultingCqlSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isLifecycleSelect(statement)), Mockito.any());
        return faultingCqlSession;
    }
}
