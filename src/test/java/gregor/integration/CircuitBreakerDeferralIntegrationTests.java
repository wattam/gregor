package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryOutcome;
import gregor.avro.WebhookEvent;
import gregor.dto.DeliveryKey;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointProbeClaim;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.route.WebhookRoute;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.camel.spi.RouteController;
import org.apache.commons.lang3.Strings;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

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
    private static final Instant DECIDED_AT = Instant.parse("2026-01-01T12:00:00Z");

    @Test
    void defersAnOpenEndpointWhileAnotherEndpointContinuesOnTheSamePartitions() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(204, 4)) {
            WebhookEvent openWebhookEvent = event(UUID.randomUUID(), 0, null);
            WebhookEvent closedWebhookEvent = event(UUID.randomUUID(), 0, null);
            Instant openUntil = DECIDED_AT.plusSeconds(1);
            EndpointCircuitBreaker endpointCircuitBreaker = deferralRun.openBreaker(openWebhookEvent, openUntil);
            deferralRun.start(SOURCE_TOPIC, AUDIT_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC)) {
                RecordMetadata openRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, openWebhookEvent);
                RecordMetadata closedRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, closedWebhookEvent);
                Assertions.assertThat(closedRecordMetadata.offset()).isGreaterThan(openRecordMetadata.offset());

                ConsumerRecord<String, Object> deferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, openWebhookEvent.getEventId());
                assertDeferral(deferralConsumerRecord, ONE_MINUTE_TOPIC, openWebhookEvent, openUntil);
                deferralRun.webhookTestReceiver.awaitRequests(closedWebhookEvent.getEventId(), 1);
                deferralRun.awaitCommit(closedRecordMetadata);
                deferralRun.rows().awaitAttempts(deliveryKey(closedWebhookEvent), 1, "attempt_number");

                Assertions.assertThat(deferralRun.webhookTestReceiver.count(openWebhookEvent.getEventId())).isZero();
                Assertions.assertThat(deferralRun.rows().attemptCount(deliveryKey(openWebhookEvent))).isZero();
                Assertions.assertThat(deferralRun.rows().healthRows(endpointHealthKey(openWebhookEvent))).isEmpty();
                Assertions.assertThat(deferralRun.breakers().findByKey(endpointHealthKey(openWebhookEvent))).contains(endpointCircuitBreaker);
                Assertions.assertThat(deferralRun.application.get(MeterRegistry.class).get(COUNTER_NAME).tags("topic", ONE_MINUTE_TOPIC).counter().count()).isEqualTo(1.0D);

                // The clock stays inside the cooldown, so the first endpoint is deferred again after its bounded wait.
                WebhookEvent closedRetryWebhookEvent = event(UUID.fromString(closedWebhookEvent.getEndpointId()), 1, DECIDED_AT);
                RecordMetadata closedRetryRecordMetadata = deferralRun.send(ONE_MINUTE_TOPIC, deferralConsumerRecord.partition(), closedRetryWebhookEvent);
                Assertions.assertThat(closedRetryRecordMetadata.offset()).isGreaterThan(deferralConsumerRecord.offset());
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(closedRetryWebhookEvent.getEventId(), 1);
                assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, openWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, openWebhookEvent, openUntil);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(openWebhookEvent.getEventId())).isZero();

                deferralRun.currentInstantReference.set(openUntil);
                deferralRun.webhookTestReceiver.awaitRequests(openWebhookEvent.getEventId(), 1);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(deliveryKey(openWebhookEvent), 1, "attempt_number, retry_count, outcome"))
                        .containsExactly(Map.of("attempt_number", 1, "retry_count", 0, "outcome", "SUCCEEDED"));
            }
        }
    }

    @Test
    void repeatsDeferralsWithoutRetryBudgetThenDeadLettersOnlyAfterTheLastRealAttempt() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(503, 4)) {
            WebhookEvent webhookEvent = event(UUID.randomUUID(), 3, DECIDED_AT);
            Instant openUntil = DECIDED_AT.plus(Duration.ofMinutes(25));
            deferralRun.openBreaker(webhookEvent, openUntil);

            try (
                    KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC, TEN_MINUTE_TOPIC);
                    KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC);
                    KafkaConsumer<String, Object> deadLetterKafkaConsumer = deferralRun.consumer(DEAD_LETTER_TOPIC)
            ) {
                deferralRun.start(ONE_HOUR_TOPIC);
                RecordMetadata inputRecordMetadata = deferralRun.send(ONE_HOUR_TOPIC, SHARED_PARTITION, webhookEvent);
                ConsumerRecord<String, Object> deferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId());
                assertDeferral(deferralConsumerRecord, TEN_MINUTE_TOPIC, webhookEvent, DECIDED_AT.plus(Duration.ofMinutes(10)));
                deferralRun.awaitCommit(inputRecordMetadata);

                for (Deferral expectedDeferral : List.of(new Deferral(10, TEN_MINUTE_TOPIC, 20), new Deferral(20, ONE_MINUTE_TOPIC, 21), new Deferral(21, ONE_MINUTE_TOPIC, 22))) {
                    deferralConsumerRecord = deferralRun.consumeAt(DECIDED_AT.plus(Duration.ofMinutes(expectedDeferral.consumedAtMinute())), deferralConsumerRecord, retryKafkaConsumer);
                    assertDeferral(deferralConsumerRecord, expectedDeferral.topic(), webhookEvent, DECIDED_AT.plus(Duration.ofMinutes(expectedDeferral.eligibleAtMinute())));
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
            WebhookEvent webhookEvent = event(UUID.randomUUID(), 0, null);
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
                    assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId()), ONE_MINUTE_TOPIC, webhookEvent, openUntil);
                    Assertions.assertThat(deferralRun.committedOffset(recordMetadata)).isEqualTo(recordMetadata.offset());
                } finally {
                    commitReleaseCountDownLatch.countDown();
                }

                // Camel replaces the consumer after the failed commit and receives the record again.
                ConsumerRecord<String, Object> copiedConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId());
                assertDeferral(copiedConsumerRecord, ONE_MINUTE_TOPIC, webhookEvent, openUntil);
                deferralRun.awaitCommit(recordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isZero();

                // The first copy claims the slot for one minute and is sent. The second copy waits for that claim.
                Instant claimExpiresAt = openUntil.plusSeconds(60);
                assertDeferral(deferralRun.consumeAt(openUntil, copiedConsumerRecord, retryKafkaConsumer), ONE_MINUTE_TOPIC, webhookEvent, claimExpiresAt);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);

                deferralRun.currentInstantReference.set(claimExpiresAt);
                deferralRun.start(ONE_MINUTE_TOPIC, AUDIT_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(webhookEvent.getEventId(), 2);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(deliveryKey(webhookEvent), 1, "attempt_number, outcome")).containsExactly(Map.of("attempt_number", 1, "outcome", "SUCCEEDED"));
            }
        }
    }

    @Test
    void opensTheBreakerAfterRepeatedFailuresThenDefersThatEndpointOnly() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(503, 1)) {
            UUID failingEndpointId = UUID.randomUUID();
            WebhookEvent laterWebhookEvent = event(failingEndpointId, 0, null);
            WebhookEvent otherWebhookEvent = event(UUID.randomUUID(), 0, null);
            deferralRun.start(SOURCE_TOPIC, AUDIT_TOPIC);

            try (
                    KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC);
                    KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC)
            ) {
                for (int failure = 0; failure < 5; failure++) {
                    Assertions.assertThat(deferralRun.rows().circuitBreakerRows(endpointHealthKey(laterWebhookEvent))).isEmpty();
                    deferralRun.currentInstantReference.set(DECIDED_AT.plusSeconds(failure));
                    WebhookEvent failingWebhookEvent = event(failingEndpointId, 0, null);
                    deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, failingWebhookEvent);
                    // The offset commits after the breaker is evaluated.
                    deferralRun.awaitCommit(KafkaTestRecords.awaitRecord(auditKafkaConsumer, failingWebhookEvent.getEventId()));
                    Assertions.assertThat(deferralRun.webhookTestReceiver.count(failingWebhookEvent.getEventId())).isEqualTo(1);
                }
                Instant openUntil = Instant.parse("2026-01-01T12:01:04Z");
                Assertions.assertThat(deferralRun.breakers().findByKey(endpointHealthKey(laterWebhookEvent))).hasValueSatisfying(endpointCircuitBreaker -> {
                    Assertions.assertThat(endpointCircuitBreaker.state()).isEqualTo(CircuitBreakerState.OPEN);
                    Assertions.assertThat(endpointCircuitBreaker.openUntil()).isEqualTo(openUntil);
                });

                deferralRun.currentInstantReference.set(Instant.parse("2026-01-01T12:00:30Z"));
                deferralRun.webhookTestReceiver.respondWith(_ -> 204);
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, laterWebhookEvent);
                RecordMetadata otherRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, otherWebhookEvent);
                assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, laterWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, laterWebhookEvent, openUntil);
                deferralRun.webhookTestReceiver.awaitRequests(otherWebhookEvent.getEventId(), 1);
                deferralRun.awaitCommit(otherRecordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(laterWebhookEvent.getEventId())).isZero();

                deferralRun.currentInstantReference.set(openUntil);
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(laterWebhookEvent.getEventId(), 1);
                Assertions.assertThat(deferralRun.rows().awaitAttempts(deliveryKey(laterWebhookEvent), 1, "attempt_number, outcome")).containsExactly(Map.of("attempt_number", 1, "outcome", "SUCCEEDED"));
            }
        }
    }

    @Test
    void sendsOneProbeAndDefersTheNextEventWhileAnotherEndpointContinuesThenRecovers() throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(204, 4)) {
            UUID halfOpenEndpointId = UUID.randomUUID();
            WebhookEvent probeWebhookEvent = event(halfOpenEndpointId, 0, null);
            WebhookEvent blockedWebhookEvent = event(halfOpenEndpointId, 0, null);
            WebhookEvent otherWebhookEvent = event(UUID.randomUUID(), 0, null);
            Instant claimExpiresAt = DECIDED_AT.plusSeconds(60);
            deferralRun.openBreaker(probeWebhookEvent, DECIDED_AT);
            // The audit consumer starts later, so the breaker stays half-open for all three events.
            deferralRun.start(SOURCE_TOPIC);

            try (
                    KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC);
                    KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC)
            ) {
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, probeWebhookEvent);
                deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, blockedWebhookEvent);
                RecordMetadata otherRecordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, otherWebhookEvent);

                assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, blockedWebhookEvent.getEventId()), ONE_MINUTE_TOPIC, blockedWebhookEvent, claimExpiresAt);
                deferralRun.awaitCommit(otherRecordMetadata);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(probeWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(blockedWebhookEvent.getEventId())).isZero();
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(otherWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.publishedCount(ONE_MINUTE_TOPIC)).isEqualTo(1L);
                Assertions.assertThat(deferralRun.publishedCount(DEAD_LETTER_TOPIC)).isZero();
                Assertions.assertThat(deferralRun.publishedCount(AUDIT_TOPIC)).isEqualTo(2L);

                deferralRun.start(AUDIT_TOPIC);
                deferralRun.awaitCommit(KafkaTestRecords.awaitRecord(auditKafkaConsumer, probeWebhookEvent.getEventId()));
                EndpointCircuitBreaker recoveredEndpointCircuitBreaker = deferralRun.breakers().findByKey(endpointHealthKey(probeWebhookEvent)).orElseThrow();
                Assertions.assertThat(recoveredEndpointCircuitBreaker.withProbeClaims(List.of())).isEqualTo(EndpointCircuitBreakerFixtures.closed(endpointHealthKey(probeWebhookEvent), 3L, DECIDED_AT));
                assertSingleClaim(recoveredEndpointCircuitBreaker, probeWebhookEvent, claimExpiresAt);

                deferralRun.currentInstantReference.set(claimExpiresAt);
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.awaitCommit(KafkaTestRecords.awaitRecord(auditKafkaConsumer, blockedWebhookEvent.getEventId()));
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(blockedWebhookEvent.getEventId())).isEqualTo(1);
                Assertions.assertThat(deferralRun.breakers().findByKey(endpointHealthKey(probeWebhookEvent))).contains(recoveredEndpointCircuitBreaker);
                Assertions.assertThat(deferralRun.application.get(MeterRegistry.class).get(PROBE_COUNTER_NAME).counter().count()).isEqualTo(1.0D);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({SOURCE_TOPIC + ", 0, " + ONE_MINUTE_TOPIC + ", 1, false", ONE_MINUTE_TOPIC + ", 3, " + DEAD_LETTER_TOPIC + ", 3, true"})
    void aFailedProbeUsesTheRetryBudgetAndReopensTheBreaker(String topic, int priorAttempts, String expectedTopic, int expectedRetryCount, boolean deadLettered) throws Exception {
        try (DeferralRun deferralRun = new DeferralRun(503, 4)) {
            WebhookEvent webhookEvent = event(UUID.randomUUID(), priorAttempts, priorAttempts == 0 ? null : DECIDED_AT);
            deferralRun.openBreaker(webhookEvent, DECIDED_AT);
            deferralRun.start(topic, AUDIT_TOPIC);

            try (
                    KafkaConsumer<String, Object> outcomeKafkaConsumer = deferralRun.consumer(expectedTopic);
                    KafkaConsumer<String, Object> auditKafkaConsumer = deferralRun.consumer(AUDIT_TOPIC)
            ) {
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
                EndpointCircuitBreaker reopenedEndpointCircuitBreaker = deferralRun.breakers().findByKey(endpointHealthKey(webhookEvent)).orElseThrow();
                Assertions.assertThat(reopenedEndpointCircuitBreaker.withProbeClaims(List.of()))
                        .isEqualTo(EndpointCircuitBreakerFixtures.open(endpointHealthKey(webhookEvent), 3L, deliveryAttempt.getAttemptedAt(), deliveryAttempt.getAttemptedAt().plusSeconds(60)));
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
            WebhookEvent webhookEvent = event(UUID.randomUUID(), 0, null);
            Instant claimExpiresAt = DECIDED_AT.plusSeconds(60);
            deferralRun.openBreaker(webhookEvent, DECIDED_AT);
            deferralRun.start(SOURCE_TOPIC);

            try (KafkaConsumer<String, Object> retryKafkaConsumer = deferralRun.consumer(ONE_MINUTE_TOPIC)) {
                RecordMetadata recordMetadata = deferralRun.send(SOURCE_TOPIC, SHARED_PARTITION, webhookEvent);
                assertDeferral(KafkaTestRecords.awaitRecord(retryKafkaConsumer, webhookEvent.getEventId()), ONE_MINUTE_TOPIC, webhookEvent, claimExpiresAt);
                deferralRun.awaitCommit(recordMetadata);
                Assertions.assertThat(commitReachedCountDownLatch.getCount()).as("the first commit failed").isZero();
                Assertions.assertThat(deferralRun.webhookTestReceiver.count(webhookEvent.getEventId())).isEqualTo(1);

                deferralRun.currentInstantReference.set(claimExpiresAt);
                deferralRun.start(ONE_MINUTE_TOPIC);
                deferralRun.webhookTestReceiver.awaitRequests(webhookEvent.getEventId(), 2);
                assertSingleClaim(deferralRun.breakers().findByKey(endpointHealthKey(webhookEvent)).orElseThrow(), webhookEvent, claimExpiresAt.plusSeconds(60));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deliversWhenTheBreakerIsUnreadable(boolean storageFails) throws Exception {
        UnaryOperator<Object> decorateBean = storageFails ? CircuitBreakerDeferralIntegrationTests::failBreakerReads : UnaryOperator.identity();
        try (DeferralRun deferralRun = new DeferralRun(204, 4, decorateBean, new DefaultKafkaClientFactory())) {
            WebhookEvent webhookEvent = event(UUID.randomUUID(), 0, null);
            deferralRun.openBreaker(webhookEvent, DECIDED_AT.plusSeconds(30));
            if (!storageFails) {
                deferralRun.rows().mutateCircuitBreaker(endpointHealthKey(webhookEvent), "state = 'UNKNOWN'");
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

    private static void assertDeferral(ConsumerRecord<String, Object> consumerRecord, String expectedTopic, WebhookEvent webhookEvent, Instant expectedNextEligibleAt) {
        Assertions.assertThat(consumerRecord.topic()).isEqualTo(expectedTopic);
        Assertions.assertThat(consumerRecord.key()).isEqualTo(webhookEvent.getEndpointId());
        Assertions.assertThat(consumerRecord.value()).isEqualTo(WebhookEvent.newBuilder(webhookEvent).setNextEligibleAt(expectedNextEligibleAt).build());
    }

    private static void assertSingleClaim(EndpointCircuitBreaker endpointCircuitBreaker, WebhookEvent webhookEvent, Instant expectedExpiresAt) {
        Assertions.assertThat(endpointCircuitBreaker.probeClaims())
                .extracting(EndpointProbeClaim::eventId, EndpointProbeClaim::replayCount, EndpointProbeClaim::attemptNumber, EndpointProbeClaim::expiresAt)
                .containsExactly(Assertions.tuple(webhookEvent.getEventId(), 0, webhookEvent.getDeliveryAttemptCount() + 1, expectedExpiresAt));
    }

    private static WebhookEvent event(UUID endpointId, int priorAttempts, Instant nextEligibleAt) {
        return new WebhookEvent(
                UUID.randomUUID().toString(),
                "deferral.test",
                CassandraTestRows.TENANT_ID.toString(),
                endpointId.toString(),
                Instant.parse("2026-01-01T11:00:00Z"),
                ByteBuffer.wrap(new byte[]{0x7b, 0x20, 0x7d}),
                priorAttempts,
                nextEligibleAt,
                priorAttempts,
                0,
                0,
                null
        );
    }

    private static DeliveryKey deliveryKey(WebhookEvent webhookEvent) {
        return CassandraTestRows.deliveryKey(UUID.fromString(webhookEvent.getEventId()), UUID.fromString(webhookEvent.getEndpointId()));
    }

    private static EndpointHealthKey endpointHealthKey(WebhookEvent webhookEvent) {
        return new EndpointHealthKey(UUID.fromString(webhookEvent.getTenantId()), UUID.fromString(webhookEvent.getEndpointId()));
    }

    private static Object failBreakerReads(Object bean) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession faultingCqlSession = Mockito.spy(cqlSession);
        Mockito.doThrow(new DriverTimeoutException("private driver detail"))
                .when(faultingCqlSession)
                .execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isCircuitBreakerSelect(statement)), Mockito.any());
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

    private static final class DeferralRun implements AutoCloseable {

        private final String groupPrefix = "it-breaker-deferral-" + UUID.randomUUID() + "-";
        private final AtomicReference<Instant> currentInstantReference = new AtomicReference<>(DECIDED_AT);
        private final WebhookTestReceiver webhookTestReceiver;
        private final ReplayTestStore replayTestStore;
        private final AdminClient adminClient;
        private final KafkaProducer<String, Object> kafkaProducer;
        private final LiveReplayApplication application;
        private final RouteController routeController;
        private final Map<TopicPartition, Long> initialOffsets;

        private DeferralRun(int httpStatus, int maximumAttempts) throws Exception {
            this(httpStatus, maximumAttempts, UnaryOperator.identity(), new DefaultKafkaClientFactory());
        }

        private DeferralRun(int httpStatus, int maximumAttempts, UnaryOperator<Object> decorateBean, KafkaClientFactory kafkaClientFactory, String... overrides) throws Exception {
            try {
                this.replayTestStore = new ReplayTestStore();
                this.webhookTestReceiver = WebhookTestReceiver.start(httpStatus);
                this.adminClient = KafkaTestRecords.adminClient();
                this.kafkaProducer = KafkaTestRecords.confluentProducer();
                Clock clock = Mockito.mock(Clock.class);
                Mockito.when(clock.instant()).thenAnswer(_ -> this.currentInstantReference.get());
                this.application = new LiveReplayApplication(
                        "30d",
                        clock,
                        decorateBean,
                        Stream.concat(
                                Stream.of(
                                        this.replayTestStore.option(),
                                        "--spring.kafka.admin.auto-create=true",
                                        "--gregor.webhook.maximum-attempts=" + maximumAttempts,
                                        "--gregor.webhook.receiver-url=" + this.webhookTestReceiver.uri()
                                ),
                                Stream.of(overrides)
                        ).toArray(String[]::new)
                );
                this.initialOffsets = KafkaTestRecords.endOffsets(this.adminClient, DeadLetterTestRecords.APPLICATION_TOPICS.toArray(String[]::new));
                CamelContext camelContext = this.application.get(CamelContext.class);
                KafkaTestRecords.isolateConsumerGroups(camelContext, this.groupPrefix, this.initialOffsets, kafkaClientFactory);
                this.routeController = camelContext.getRouteController();
                for (String routeId : List.of(WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT, WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT, WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT)) {
                    this.routeController.startRoute(routeId);
                }
            } catch (Throwable throwable) {
                // The caller never receives this instance, so it cannot close what is already open.
                try {
                    this.close();
                } catch (RuntimeException closeRuntimeException) {
                    throwable.addSuppressed(closeRuntimeException);
                }
                throw throwable;
            }
        }

        private void start(String... topics) throws Exception {
            for (String topic : topics) {
                this.routeController.startRoute(KafkaTestRecords.consumerRoute(topic));
            }
        }

        private void stop(String topic) throws Exception {
            KafkaTestRecords.stopRetryConsumer(this.routeController, KafkaTestRecords.consumerRoute(topic));
        }

        private EndpointCircuitBreakerRepository breakers() {
            return this.application.get(EndpointCircuitBreakerRepository.class);
        }

        private CassandraTestRows rows() {
            return this.application.rows();
        }

        private EndpointCircuitBreaker openBreaker(WebhookEvent webhookEvent, Instant openUntil) {
            EndpointCircuitBreaker endpointCircuitBreaker = EndpointCircuitBreakerFixtures.open(endpointHealthKey(webhookEvent), 1L, DECIDED_AT.minusSeconds(1), openUntil);
            Assertions.assertThat(this.breakers().insertIfAbsent(endpointCircuitBreaker)).isTrue();
            return endpointCircuitBreaker;
        }

        private RecordMetadata send(String topic, int partition, WebhookEvent webhookEvent) throws Exception {
            return this.kafkaProducer.send(new ProducerRecord<>(topic, partition, webhookEvent.getEndpointId(), webhookEvent)).get(10, TimeUnit.SECONDS);
        }

        private KafkaConsumer<String, Object> consumer(String... topics) {
            Map<TopicPartition, Long> topicOffsets = new HashMap<>(this.initialOffsets);
            topicOffsets.keySet().removeIf(topicPartition -> !List.of(topics).contains(topicPartition.topic()));
            return KafkaTestRecords.consumer(topicOffsets);
        }

        // Consumes one deferred record at the given time and returns the deferral that replaces it.
        private ConsumerRecord<String, Object> consumeAt(Instant instant, ConsumerRecord<String, Object> deferralConsumerRecord, KafkaConsumer<String, Object> retryKafkaConsumer) throws Exception {
            this.currentInstantReference.set(instant);
            this.start(deferralConsumerRecord.topic());
            ConsumerRecord<String, Object> nextDeferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, ((WebhookEvent) deferralConsumerRecord.value()).getEventId());
            this.awaitCommit(deferralConsumerRecord);
            // A waiting consumer does not recalculate its delay until it restarts.
            this.stop(deferralConsumerRecord.topic());
            return nextDeferralConsumerRecord;
        }

        private void awaitCommit(ConsumerRecord<String, Object> consumerRecord) throws Exception {
            KafkaTestRecords.awaitCommit(this.adminClient, this.groupPrefix + consumerRecord.topic(), consumerRecord);
        }

        private void awaitCommit(RecordMetadata recordMetadata) throws Exception {
            this.awaitCommit(new ConsumerRecord<>(recordMetadata.topic(), recordMetadata.partition(), recordMetadata.offset(), null, null));
        }

        private long committedOffset(RecordMetadata recordMetadata) throws Exception {
            return KafkaTestRecords.committedOffset(this.adminClient, this.groupPrefix + recordMetadata.topic(), new TopicPartition(recordMetadata.topic(), recordMetadata.partition()));
        }

        private long publishedCount(String topic) throws Exception {
            return KafkaTestRecords.endOffsets(this.adminClient, topic).entrySet().stream().mapToLong(entry -> entry.getValue() - this.initialOffsets.get(entry.getKey())).sum();
        }

        @Override
        public void close() {
            // Resources close in reverse order. A failed close does not skip the rest, and unset fields are ignored.
            try (this.replayTestStore; this.webhookTestReceiver; this.adminClient; this.kafkaProducer) {
                if (Objects.nonNull(this.application)) {
                    this.application.close();
                }
            }
        }
    }
}
