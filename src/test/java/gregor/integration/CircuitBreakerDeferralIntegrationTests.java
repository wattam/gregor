package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryOutcome;
import gregor.avro.WebhookEvent;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointProbeClaim;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.commons.lang3.Strings;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

class CircuitBreakerDeferralIntegrationTests {

    private static final String SOURCE_TOPIC = "webhook-events";
    private static final String ONE_MINUTE_TOPIC = "webhook-events-retry-1m";
    private static final String TEN_MINUTE_TOPIC = "webhook-events-retry-10m";
    private static final String ONE_HOUR_TOPIC = "webhook-events-retry-1h";
    private static final String AUDIT_TOPIC = "persist-delivery-attempt";
    private static final String DEAD_LETTER_TOPIC = "webhook-events-dead-letter";
    private static final String COUNTER_NAME = "gregor.webhook.delivery.deferrals";
    private static final String PROBE_COUNTER_NAME = "gregor.endpoint.circuit.breaker.probes";
    private static final int SHARED_PARTITION = 0;
    private static final Instant DECIDED_AT = DeferralRun.DECIDED_AT;

    @Test
    void defersAnOpenEndpointWhileAnotherEndpointContinuesOnTheSamePartitions() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(204, 4)) {
            WebhookEvent openWebhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            WebhookEvent closedWebhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            Instant openUntil = DECIDED_AT.plusSeconds(1);
            EndpointCircuitBreaker endpointCircuitBreaker = deferralRun.openBreaker(openWebhookEvent, openUntil);
            deferralRun.start(SOURCE_TOPIC, AUDIT_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC)) {
                RecordMetadata openRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, openWebhookEvent);
                RecordMetadata closedRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, closedWebhookEvent);
                Assertions.assertThat(closedRecordMetadata.offset()).isGreaterThan(openRecordMetadata.offset());

                ConsumerRecord<String, Object> deferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, openWebhookEvent.getEventId());
                DeferralRun.assertDeferral(deferralConsumerRecord, ONE_MINUTE_TOPIC, openWebhookEvent, openUntil);
                deferralRun.webhookTestReceiver.awaitRequests(closedWebhookEvent.getEventId(), 1);
                deferralRun.awaitCommit(closedRecordMetadata);
                deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(closedWebhookEvent), 1, "attempt_number");

                Assertions.assertThat(deferralRun.webhookTestReceiver.count(openWebhookEvent.getEventId())).isZero();
                Assertions.assertThat(deferralRun.rows().attemptCount(DeferralRun.deliveryKey(openWebhookEvent))).isZero();
                Assertions.assertThat(deferralRun.rows().healthRows(DeferralRun.endpointHealthKey(openWebhookEvent))).isEmpty();
                Assertions.assertThat(deferralRun.breakers().findByKey(DeferralRun.endpointHealthKey(openWebhookEvent))).contains(endpointCircuitBreaker);
                Assertions.assertThat(deferralRun.application.get(MeterRegistry.class).get(COUNTER_NAME).tags("topic", ONE_MINUTE_TOPIC, "reason", "CIRCUIT_BREAKER").counter().count()).isEqualTo(1.0D);

                // The clock stays inside the cooldown, so the first endpoint is deferred again after its bounded wait.
                WebhookEvent closedRetryWebhookEvent = DeferralRun.event(UUID.fromString(closedWebhookEvent.getEndpointId()), 1, DECIDED_AT);
                RecordMetadata closedRetryRecordMetadata = deferralRun.send(ONE_MINUTE_TOPIC, deferralConsumerRecord.partition(), closedRetryWebhookEvent);
                Assertions.assertThat(closedRetryRecordMetadata.offset()).isGreaterThan(deferralConsumerRecord.offset());
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(closedRetryWebhookEvent.getEventId(), 1);
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, openWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, openWebhookEvent, openUntil);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(openWebhookEvent.getEventId())).isZero();

                deferralRun.currentInstantReference.set(openUntil);
                deferralRun.webhookTestReceiver.awaitRequests(openWebhookEvent.getEventId(), 1);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(openWebhookEvent), 1, "attempt_number, retry_count, outcome")).containsExactly(Map.of("attempt_number", 1, "retry_count", 0, "outcome", "SUCCEEDED"));
            }
        }
    }

    @Test
    void repeatsDeferralsWithoutRetryBudgetThenDeadLettersOnlyAfterTheLastRealAttempt() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(503, 4)) {
            WebhookEvent webhookEvent = DeferralRun.event(UUID.randomUUID(), 3, DECIDED_AT);
            Instant openUntil = DECIDED_AT.plus(Duration.ofMinutes(25));
            deferralRun.openBreaker(webhookEvent, openUntil);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC, TEN_MINUTE_TOPIC); KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC); KafkaConsumer<String, Object> deadLetterKafkaConsumer = deferralRun.consumer(DEAD_LETTER_TOPIC)) {
                deferralRun.start(ONE_HOUR_TOPIC);
                RecordMetadata inputRecordMetadata = deferralRun.send(ONE_HOUR_TOPIC, SHARED_PARTITION, webhookEvent);
                ConsumerRecord<String, Object> deferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId());
                DeferralRun.assertDeferral(deferralConsumerRecord, TEN_MINUTE_TOPIC, webhookEvent, DECIDED_AT.plus(Duration.ofMinutes(10)));
                deferralRun.awaitCommit(inputRecordMetadata);

                for (Deferral expectedDeferral : List.of(new Deferral(10, TEN_MINUTE_TOPIC, 20), new Deferral(20, ONE_MINUTE_TOPIC, 21), new Deferral(21, ONE_MINUTE_TOPIC, 22))) {
                    deferralConsumerRecord = deferralRun.consumeAt(DECIDED_AT.plus(Duration.ofMinutes(expectedDeferral.consumedAtMinute())), deferralConsumerRecord, retryKafkaConsumer);
                    DeferralRun.assertDeferral(deferralConsumerRecord, expectedDeferral.topic(), webhookEvent, DECIDED_AT.plus(Duration.ofMinutes(expectedDeferral.eligibleAtMinute())));
                }
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isZero();

                deferralRun.currentInstantReference.set(openUntil);
                deferralRun.start(ONE_MINUTE_TOPIC);
                DeliveryAttempt deliveryAttempt = (DeliveryAttempt) KafkaTestRecords.awaitRecord(auditKafkaConsumer, webhookEvent.getEventId()).value();
                WebhookEvent deadLetterWebhookEvent = (WebhookEvent) KafkaTestRecords.awaitRecord(deadLetterKafkaConsumer, webhookEvent.getEventId()).value();
                deferralRun.awaitCommit(deferralConsumerRecord);

                Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(4);
                Assertions.assertThat(deliveryAttempt.getRetryCount()).isEqualTo(3);
                Assertions.assertThat(deliveryAttempt.getDeadLettered()).isTrue();
                Assertions.assertThat(deadLetterWebhookEvent.getDeliveryAttemptCount()).isEqualTo(4);
                Assertions.assertThat(deadLetterWebhookEvent.getRetryCount()).isEqualTo(3);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.publishedCount(DEAD_LETTER_TOPIC)).isEqualTo(1L);
            }
        }
    }

    @Test
    void redeliversAnAcknowledgedDeferralAfterAFailedCommit() throws Exception {
        CountDownLatch commitReachedCountDownLatch = new CountDownLatch(1);
        CountDownLatch commitReleaseCountDownLatch = new CountDownLatch(1);
        try (DeferralRun deferralRun = new DeferralRun(204, 4, UnaryOperator.identity(), failFirstSourceCommit(commitReachedCountDownLatch, commitReleaseCountDownLatch))) {
            WebhookEvent webhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            Instant openUntil = DECIDED_AT.plusSeconds(30);
            deferralRun.openBreaker(webhookEvent, openUntil);
            // The audit consumer stays stopped, so the breaker is still half-open when the second copy arrives.
            deferralRun.start(SOURCE_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC)) {
                RecordMetadata recordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, webhookEvent);
                try {
                    Assertions.assertThat(commitReachedCountDownLatch.await(20, TimeUnit.SECONDS)).isTrue();
                    // The deferral is already readable while the commit is held.
                    Assertions.assertThat(deferralRun.publishedCount(ONE_MINUTE_TOPIC)).isEqualTo(1L);
                    DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId()), ONE_MINUTE_TOPIC, webhookEvent, openUntil);
                    Assertions.assertThat(deferralRun.committedOffset(recordMetadata)).isEqualTo(recordMetadata.offset());
                } finally {
                    commitReleaseCountDownLatch.countDown();
                }

                // Camel replaces the consumer after the failed commit and receives the record again.
                ConsumerRecord<String, Object> copiedConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId());
                DeferralRun.assertDeferral(copiedConsumerRecord, ONE_MINUTE_TOPIC, webhookEvent, openUntil);
                deferralRun.awaitCommit(recordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isZero();

                // The first copy claims the slot for one minute and is sent. The second copy waits for that claim.
                Instant claimExpiresAt = openUntil.plusSeconds(60);
                DeferralRun.assertDeferral(deferralRun.consumeAt(openUntil, copiedConsumerRecord, retryKafkaConsumer), ONE_MINUTE_TOPIC, webhookEvent, claimExpiresAt);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);

                deferralRun.currentInstantReference.set(claimExpiresAt);
                deferralRun.start(ONE_MINUTE_TOPIC, AUDIT_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(webhookEvent.getEventId(), 2);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(webhookEvent), 1, "attempt_number, outcome")).containsExactly(Map.of("attempt_number", 1, "outcome", "SUCCEEDED"));
            }
        }
    }

    @Test
    void opensTheBreakerAfterRepeatedFailuresThenDefersThatEndpointOnly() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(503, 1)) {
            UUID failingEndpointId = UUID.randomUUID();
            WebhookEvent laterWebhookEvent = DeferralRun.event(failingEndpointId, 0, null);
            WebhookEvent otherWebhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            deferralRun.start(SOURCE_TOPIC, AUDIT_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC); KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC)) {
                for (int failure = 0; failure < 5; failure++) {
                    Assertions.assertThat(deferralRun.rows().circuitBreakerRows(DeferralRun.endpointHealthKey(laterWebhookEvent))).isEmpty();
                    deferralRun.currentInstantReference.set(DECIDED_AT.plusSeconds(failure));
                    WebhookEvent failingWebhookEvent = DeferralRun.event(failingEndpointId, 0, null);
                    deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, failingWebhookEvent);
                    // The offset commits after the breaker is evaluated.
                    deferralRun.awaitCommit(KafkaTestRecords.awaitRecord(auditKafkaConsumer, failingWebhookEvent.getEventId()));
                    Assertions.assertThat(deferralRun.webhookTestReceiver.count(failingWebhookEvent.getEventId())).isEqualTo(1);
                }
                Instant openUntil = Instant.parse("2026-01-01T12:01:04Z");
                Assertions.assertThat(deferralRun.breakers().findByKey(DeferralRun.endpointHealthKey(laterWebhookEvent))).hasValueSatisfying(endpointCircuitBreaker -> {
                    Assertions.assertThat(endpointCircuitBreaker.state()).isEqualTo(CircuitBreakerState.OPEN);
                    Assertions.assertThat(endpointCircuitBreaker.openUntil()).isEqualTo(openUntil);
                });

                deferralRun.currentInstantReference.set(Instant.parse("2026-01-01T12:00:30Z"));
                deferralRun.webhookTestReceiver.respondWith(_ -> 204);
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, laterWebhookEvent);
                RecordMetadata otherRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, otherWebhookEvent);
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, laterWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, laterWebhookEvent, openUntil);
                deferralRun.webhookTestReceiver.awaitRequests(otherWebhookEvent.getEventId(), 1);
                deferralRun.awaitCommit(otherRecordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(laterWebhookEvent.getEventId())).isZero();

                deferralRun.currentInstantReference.set(openUntil);
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(laterWebhookEvent.getEventId(), 1);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(DeferralRun.deliveryKey(laterWebhookEvent), 1, "attempt_number, outcome")).containsExactly(Map.of("attempt_number", 1, "outcome", "SUCCEEDED"));
            }
        }
    }

    @Test
    void sendsOneProbeAndDefersTheNextEventWhileAnotherEndpointContinuesThenRecovers() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(204, 4)) {
            UUID halfOpenEndpointId = UUID.randomUUID();
            WebhookEvent probeWebhookEvent = DeferralRun.event(halfOpenEndpointId, 0, null);
            WebhookEvent blockedWebhookEvent = DeferralRun.event(halfOpenEndpointId, 0, null);
            WebhookEvent otherWebhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            Instant claimExpiresAt = DECIDED_AT.plusSeconds(60);
            deferralRun.openBreaker(probeWebhookEvent, DECIDED_AT);
            // The audit consumer starts later, so the breaker stays half-open for all three events.
            deferralRun.start(SOURCE_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC); KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC)) {
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, probeWebhookEvent);
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, blockedWebhookEvent);
                RecordMetadata otherRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, otherWebhookEvent);

                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, blockedWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, blockedWebhookEvent, claimExpiresAt);
                deferralRun.awaitCommit(otherRecordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(probeWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(blockedWebhookEvent.getEventId())).isZero();
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(otherWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.publishedCount(ONE_MINUTE_TOPIC)).isEqualTo(1L);
                Assertions.assertThat(deferralRun.publishedCount(DEAD_LETTER_TOPIC)).isZero();
                Assertions.assertThat(deferralRun.publishedCount(AUDIT_TOPIC)).isEqualTo(2L);

                deferralRun.start(AUDIT_TOPIC);
                deferralRun.awaitCommit(KafkaTestRecords.awaitRecord(auditKafkaConsumer, probeWebhookEvent.getEventId()));
                EndpointCircuitBreaker recoveredEndpointCircuitBreaker = deferralRun.breakers().findByKey(DeferralRun.endpointHealthKey(probeWebhookEvent)).orElseThrow();
                Assertions.assertThat(recoveredEndpointCircuitBreaker.withProbeClaims(List.of())).isEqualTo(EndpointCircuitBreakerFixtures.closed(DeferralRun.endpointHealthKey(probeWebhookEvent), 3L, DECIDED_AT));
                assertSingleClaim(recoveredEndpointCircuitBreaker, probeWebhookEvent, claimExpiresAt);

                deferralRun.currentInstantReference.set(claimExpiresAt);
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.awaitCommit(KafkaTestRecords.awaitRecord(auditKafkaConsumer, blockedWebhookEvent.getEventId()));
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(blockedWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.breakers().findByKey(DeferralRun.endpointHealthKey(probeWebhookEvent))).contains(recoveredEndpointCircuitBreaker);
                Assertions.assertThat(deferralRun.application.get(MeterRegistry.class).get(PROBE_COUNTER_NAME).counter().count()).isEqualTo(1.0D);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({SOURCE_TOPIC + ", 0, " + ONE_MINUTE_TOPIC + ", 1, false", ONE_MINUTE_TOPIC + ", 3, " + DEAD_LETTER_TOPIC + ", 3, true"})
    void aFailedProbeUsesTheRetryBudgetAndReopensTheBreaker(String topic, int priorAttempts, String expectedTopic, int expectedRetryCount, boolean deadLettered) throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(503, 4)) {
            WebhookEvent webhookEvent = DeferralRun.event(UUID.randomUUID(), priorAttempts, priorAttempts == 0 ? null : DECIDED_AT);
            deferralRun.openBreaker(webhookEvent, DECIDED_AT);
            deferralRun.start(topic, AUDIT_TOPIC);

            try (KafkaConsumer<String, Object> outcomeKafkaConsumer = deferralRun.consumer(expectedTopic); KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC)) {
                deferralRun.send(topic, SHARED_PARTITION, webhookEvent);
                WebhookEvent outcomeWebhookEvent = (WebhookEvent) KafkaTestRecords.awaitRecord(outcomeKafkaConsumer, webhookEvent.getEventId()).value();
                ConsumerRecord<String, Object> auditConsumerRecord = KafkaTestRecords.awaitRecord(auditKafkaConsumer, webhookEvent.getEventId());
                deferralRun.awaitCommit(auditConsumerRecord);

                DeliveryAttempt deliveryAttempt = (DeliveryAttempt) auditConsumerRecord.value();
                Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(priorAttempts + 1);
                Assertions.assertThat(deliveryAttempt.getRetryCount()).isEqualTo(priorAttempts);
                Assertions.assertThat(deliveryAttempt.getDeadLettered()).isEqualTo(deadLettered);
                Assertions.assertThat(outcomeWebhookEvent.getDeliveryAttemptCount()).isEqualTo(priorAttempts + 1);
                Assertions.assertThat(outcomeWebhookEvent.getRetryCount()).isEqualTo(expectedRetryCount);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);
                EndpointCircuitBreaker reopenedEndpointCircuitBreaker = deferralRun.breakers().findByKey(DeferralRun.endpointHealthKey(webhookEvent)).orElseThrow();
                Assertions.assertThat(reopenedEndpointCircuitBreaker.withProbeClaims(List.of())).isEqualTo(EndpointCircuitBreakerFixtures.open(DeferralRun.endpointHealthKey(webhookEvent), 3L, deliveryAttempt.getAttemptedAt(), deliveryAttempt.getAttemptedAt().plusSeconds(60)));
                assertSingleClaim(reopenedEndpointCircuitBreaker, webhookEvent, DECIDED_AT.plusSeconds(60));
            }
        }
    }

    // The limit of two leaves a free slot that the redelivered probe must not use.
    @Test
    void defersARedeliveredProbeUntilItsClaimExpiresThenSendsItAgain() throws Exception {
        CountDownLatch commitReachedCountDownLatch = new CountDownLatch(1);
        CountDownLatch openCountDownLatch = new CountDownLatch(0);
        try (DeferralRun deferralRun = new DeferralRun(204, 4, UnaryOperator.identity(), failFirstSourceCommit(commitReachedCountDownLatch, openCountDownLatch), "--gregor.webhook.circuit-breaker.half-open-maximum-probes=2")) {
            WebhookEvent webhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            Instant claimExpiresAt = DECIDED_AT.plusSeconds(60);
            deferralRun.openBreaker(webhookEvent, DECIDED_AT);
            deferralRun.start(SOURCE_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC)) {
                RecordMetadata recordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, webhookEvent);
                DeferralRun.assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId()), ONE_MINUTE_TOPIC, webhookEvent, claimExpiresAt);
                deferralRun.awaitCommit(recordMetadata);
                Assertions.assertThat(commitReachedCountDownLatch.getCount()).as("the first commit failed").isZero();
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);

                deferralRun.currentInstantReference.set(claimExpiresAt);
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(webhookEvent.getEventId(), 2);
                assertSingleClaim(deferralRun.breakers().findByKey(DeferralRun.endpointHealthKey(webhookEvent)).orElseThrow(), webhookEvent, claimExpiresAt.plusSeconds(60));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deliversWhenTheBreakerIsUnreadable(boolean storageFails) throws Exception {
        UnaryOperator<Object> decorateBean = storageFails ? CircuitBreakerDeferralIntegrationTests::failBreakerReads : UnaryOperator.identity();
        try (DeferralRun deferralRun = new DeferralRun(204, 4, decorateBean, new DefaultKafkaClientFactory())) {
            WebhookEvent webhookEvent = DeferralRun.event(UUID.randomUUID(), 0, null);
            deferralRun.openBreaker(webhookEvent, DECIDED_AT.plusSeconds(30));
            if (!storageFails) {
                deferralRun.rows().mutateCircuitBreaker(DeferralRun.endpointHealthKey(webhookEvent), "state = 'UNKNOWN'");
            }
            // The audit consumer stays stopped, because it cannot evaluate an unreadable breaker.
            deferralRun.start(SOURCE_TOPIC);

            try (KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC)) {
                RecordMetadata recordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, webhookEvent);
                DeliveryAttempt deliveryAttempt = (DeliveryAttempt) KafkaTestRecords.awaitRecord(auditKafkaConsumer, webhookEvent.getEventId()).value();
                deferralRun.awaitCommit(recordMetadata);

                Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(1);
                Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(DeliveryOutcome.SUCCEEDED);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.publishedCount(ONE_MINUTE_TOPIC)).isZero();
            }
        }
    }

    private static void assertSingleClaim(EndpointCircuitBreaker endpointCircuitBreaker, WebhookEvent webhookEvent, Instant expectedExpiresAt) {
        Assertions.assertThat(endpointCircuitBreaker.probeClaims()).extracting(EndpointProbeClaim::eventId, EndpointProbeClaim::replayCount, EndpointProbeClaim::attemptNumber, EndpointProbeClaim::expiresAt).containsExactly(Assertions.tuple(webhookEvent.getEventId(), 0, webhookEvent.getDeliveryAttemptCount() + 1, expectedExpiresAt));
    }

    private static Object failBreakerReads(Object bean) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession faultingCqlSession = Mockito.spy(cqlSession);
        Mockito.doThrow(new DriverTimeoutException("private driver detail")).when(faultingCqlSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isCircuitBreakerSelect(statement)), Mockito.any());
        return faultingCqlSession;
    }

    private static KafkaClientFactory failFirstSourceCommit(CountDownLatch commitReachedCountDownLatch, CountDownLatch commitReleaseCountDownLatch) {
        return new DefaultKafkaClientFactory() {
            @Override
            public Consumer<Object, Object> getConsumer(Properties properties) {
                if (!Strings.CS.endsWith(properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG), "-" + SOURCE_TOPIC)) {
                    return new KafkaConsumer<>(properties);
                }
                return new KafkaConsumer<>(properties) {
                    @Override
                    public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
                        // The fixture seeds every partition at once. A route commits one partition.
                        if (offsets.size() == 1 && commitReachedCountDownLatch.getCount() > 0) {
                            commitReachedCountDownLatch.countDown();
                            try {
                                // Holds the failure so that redelivery cannot start before the test releases it.
                                if (!commitReleaseCountDownLatch.await(60, TimeUnit.SECONDS)) {
                                    throw new KafkaException("commit was not released");
                                }
                            } catch (InterruptedException interruptedException) {
                                Thread.currentThread().interrupt();
                            }
                            throw new KafkaException("commit failed");
                        }
                        super.commitSync(offsets, timeout);
                    }
                };
            }
        };
    }

    private record Deferral(int consumedAtMinute, String topic, int eligibleAtMinute) {}
}
