package gregor.route;

import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.RestComponent;
import gregor.config.OfflineKafkaTest;
import gregor.config.properties.WebhookProperties;
import gregor.dto.DeliveryAttemptResult;
import gregor.dto.DeliveryOutcome;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import gregor.entity.EndpointProbeClaimFixtures;
import gregor.exception.CircuitBreakerReadInterruptedException;
import gregor.exception.EligibilityWaitInterruptedException;
import gregor.exception.EndpointLifecycleReadInterruptedException;
import gregor.exception.InvalidWebhookEnvelopeException;
import gregor.exception.ProbeClaimInterruptedException;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointLifecycleRepository;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.support.TypeConverterSupport;
import org.apache.camel.test.spring.junit5.CamelSpringBootTest;
import org.apache.camel.test.spring.junit5.UseAdviceWith;
import org.apache.commons.lang3.Strings;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

@UseAdviceWith
@OfflineKafkaTest
@CamelSpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = "gregor.webhook.maximum-attempts=4")
class WebhookRouteTests {

    private static final String INPUT = "direct:delivery-input";
    private static final String ATTEMPT_OUTPUT = "mock:delivery-attempt";
    private static final String RETRY_OUTPUT = "mock:retry-event";
    private static final String DEAD_LETTER_OUTPUT = "mock:dead-letter";
    private static final String DEFERRAL_OUTPUT = "mock:deferral-";
    private static final List<String> RETRY_TOPICS = List.of("webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h");
    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final Instant DECIDED_AT = Instant.parse("2026-01-01T12:00:00Z");
    private static final EndpointCircuitBreaker HALF_OPEN_ENDPOINT_CIRCUIT_BREAKER = EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, DECIDED_AT.minusSeconds(60), DECIDED_AT);
    private static final String ELIGIBILITY_INPUT = "mock:retry-eligibility";
    private static final String INVALID_HEADER = "private-header-marker";
    private static final String PAYLOAD = "private-payload-marker";
    private static final String EXPECTED_METADATA_ERROR = "Kafka manual commit metadata is missing or invalid";

    @Autowired
    private CamelContext camelContext;
    @Autowired
    private ProducerTemplate producerTemplate;
    @MockitoBean
    private RestComponent restComponent;
    @MockitoBean
    private ConfluentAvroValueReader confluentAvroValueReader;
    @MockitoBean
    private EndpointCircuitBreakerRepository endpointCircuitBreakerRepository;
    @MockitoBean
    private EndpointLifecycleRepository endpointLifecycleRepository;

    private final byte[] valueBytes = {0, 0, 0, 0, 17, 1};
    @MockitoSpyBean
    private WebhookProperties webhookProperties;
    @MockitoSpyBean
    private Clock clock;

    @ParameterizedTest
    @CsvSource({"webhook-events, , 4, 101, RETRYABLE_FAILURE, 0, 0, NONE, webhook-events-retry-1m, HTTP/attempt/retry/commit", "webhook-events, , 1, 101, RETRYABLE_FAILURE, 0, 0, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events, , 4, 408, RETRYABLE_FAILURE, 0, 0, NONE, webhook-events-retry-1m, HTTP/attempt/retry/commit", "webhook-events-retry-1m, 1970-01-01T00:01:00Z, 4, 429, RETRYABLE_FAILURE, 1, 1, NONE, webhook-events-retry-10m, HTTP/attempt/retry/commit", "webhook-events-retry-1m, 1970-01-01T00:01:00Z, 4, 503, RETRYABLE_FAILURE, 1, 2, NONE, webhook-events-retry-1h, HTTP/attempt/retry/commit", "webhook-events, , 4, 503, RETRYABLE_FAILURE, 0, 0, ATTEMPT, , HTTP/attempt", "webhook-events-retry-1m, 1970-01-01T00:01:00Z, 4, 503, RETRYABLE_FAILURE, 1, 2, ATTEMPT, , HTTP/attempt", "webhook-events, , 4, 503, RETRYABLE_FAILURE, 0, 0, RETRY, webhook-events-retry-1m, HTTP/attempt/retry", "webhook-events-retry-1m, 1970-01-01T00:01:00Z, 4, 503, RETRYABLE_FAILURE, 1, 2, RETRY, webhook-events-retry-1h, HTTP/attempt/retry", "webhook-events, , 4, 204, SUCCEEDED, 0, 0, NONE, , HTTP/attempt/commit", "webhook-events-retry-1h, 1970-01-01T00:01:00Z, 4, 299, SUCCEEDED, 3, 3, NONE, , HTTP/attempt/commit", "webhook-events, , 4, 400, PERMANENT_FAILURE, 0, 0, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events, 1970-01-01T00:01:00Z, 4, 400, PERMANENT_FAILURE, 0, 0, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events-retry-1m, 1970-01-01T00:01:00Z, 4, 302, PERMANENT_FAILURE, 1, 1, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events, , 1, 503, RETRYABLE_FAILURE, 0, 0, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events-retry-1m, 1970-01-01T00:01:00Z, 2, 503, RETRYABLE_FAILURE, 1, 1, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events-retry-10m, 1970-01-01T00:01:00Z, 3, 408, RETRYABLE_FAILURE, 2, 2, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events-retry-1h, 1970-01-01T00:01:00Z, 4, 429, RETRYABLE_FAILURE, 3, 3, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events, , 4, 503, RETRYABLE_FAILURE, 0, 3, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events-retry-1m, 1970-01-01T00:01:00Z, 4, 503, RETRYABLE_FAILURE, 1, 7, NONE, , HTTP/dead-letter/attempt/commit", "webhook-events, , 4, 400, PERMANENT_FAILURE, 0, 0, DEAD_LETTER, , HTTP/dead-letter", "webhook-events-retry-1h, 1970-01-01T00:01:00Z, 4, 503, RETRYABLE_FAILURE, 3, 3, ATTEMPT, , HTTP/dead-letter/attempt"})
    void publishesOnceInOrderAndCommitsOnlyAfterRequiredSends(String topic, Instant nextEligibleAt, int maximumAttempts, int httpStatus, DeliveryOutcome deliveryOutcome, int priorAttempts, int retryCount, FailedPublication failedPublication, String expectedRetryTopic, String expectedOperations) throws Exception {
        Mockito.doReturn(maximumAttempts).when(this.webhookProperties).maximumAttempts();
        String consumerRoute = this.adviseDeliveryRoutes(topic);

        List<String> operations = new ArrayList<>();
        int replayCount = Objects.equals(topic, "webhook-events") ? 0 : 2;
        Instant createdAt = Instant.EPOCH;
        ByteBuffer payloadByteBuffer = ByteBuffer.wrap(new byte[]{9, 0, -1, 10, 32, 9}, 1, 4);
        WebhookEvent webhookEvent = new WebhookEvent("event-1", "order.created", "tenant-1", "endpoint-1", createdAt, payloadByteBuffer, retryCount, nextEligibleAt, priorAttempts, replayCount, 0, null);
        DeliveryFailureDetails deliveryFailureDetails = Objects.equals(deliveryOutcome, DeliveryOutcome.SUCCEEDED) ? null : new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null);
        IllegalStateException publicationException = new IllegalStateException("publication failed at " + failedPublication);
        Mockito.when(this.confluentAvroValueReader.readWebhookEvent(this.valueBytes)).thenReturn(webhookEvent);
        Mockito.when(this.restComponent.sendWebhook(webhookEvent)).thenAnswer(_ -> {
            operations.add("HTTP");
            return new DeliveryAttemptResult(deliveryOutcome, httpStatus, 1L, Instant.EPOCH, Instant.EPOCH, deliveryFailureDetails);
        });
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        Mockito.doAnswer(_ -> {
            operations.add("commit");
            return null;
        }).when(kafkaManualCommit).commit();

        MockEndpoint attemptMockEndpoint = this.camelContext.getEndpoint(ATTEMPT_OUTPUT, MockEndpoint.class);
        attemptMockEndpoint.whenAnyExchangeReceived(_ -> {
            operations.add("attempt");
            if (Objects.equals(failedPublication, FailedPublication.ATTEMPT)) {
                throw publicationException;
            }
        });
        MockEndpoint retryMockEndpoint = this.camelContext.getEndpoint(RETRY_OUTPUT, MockEndpoint.class);
        retryMockEndpoint.whenAnyExchangeReceived(_ -> {
            operations.add("retry");
            if (Objects.equals(failedPublication, FailedPublication.RETRY)) {
                throw publicationException;
            }
        });
        MockEndpoint deadLetterMockEndpoint = this.camelContext.getEndpoint(DEAD_LETTER_OUTPUT, MockEndpoint.class);
        deadLetterMockEndpoint.whenAnyExchangeReceived(_ -> {
            operations.add("dead-letter");
            if (Objects.equals(failedPublication, FailedPublication.DEAD_LETTER)) {
                throw publicationException;
            }
        });
        this.startDeliveryRoutes(consumerRoute);

        Throwable publicationFailure = Assertions.catchThrowable(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, this.valueBytes, Map.of(KafkaConstants.MANUAL_COMMIT, kafkaManualCommit, KafkaConstants.KEY, "wrong-inbound-key", KafkaConstants.TOPIC, topic, KafkaConstants.PARTITION, 11, "source-metadata", "discard", "webhook-signature", "discard")));

        if (Objects.equals(failedPublication, FailedPublication.NONE)) {
            Assertions.assertThat(publicationFailure).isNull();
        } else if (Objects.equals(failedPublication, FailedPublication.DEAD_LETTER)) {
            Assertions.assertThat(publicationFailure).hasRootCauseMessage("Dead-letter publication failed [topic=webhook-events-dead-letter]");
        } else {
            Assertions.assertThat(publicationFailure).hasRootCause(publicationException);
        }
        Assertions.assertThat(operations).containsExactly(expectedOperations.split("/"));
        boolean terminal = Strings.CS.contains(expectedOperations, "/dead-letter");
        if (terminal) {
            WebhookEvent expectedWebhookEvent = new WebhookEvent("event-1", "order.created", "tenant-1", "endpoint-1", createdAt, ByteBuffer.wrap(new byte[]{0, -1, 10, 32}), retryCount, nextEligibleAt, priorAttempts + 1, replayCount, 0, null);
            Assertions.assertThat(deadLetterMockEndpoint.getExchanges()).singleElement().satisfies(exchange -> {
                Assertions.assertThat(exchange.getMessage().getBody()).isEqualTo(expectedWebhookEvent);
                Assertions.assertThat(exchange.getMessage().getHeaders()).containsExactlyEntriesOf(Map.of(KafkaConstants.KEY, "endpoint-1"));
            });
        } else {
            Assertions.assertThat(deadLetterMockEndpoint.getExchanges()).isEmpty();
        }
        if (Objects.equals(failedPublication, FailedPublication.DEAD_LETTER)) {
            Assertions.assertThat(attemptMockEndpoint.getExchanges()).isEmpty();
        } else {
            Assertions.assertThat(attemptMockEndpoint.getExchanges()).singleElement().satisfies(exchange -> {
                DeliveryAttempt deliveryAttempt = exchange.getMessage().getBody(DeliveryAttempt.class);
                Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(priorAttempts + 1);
                Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(gregor.avro.DeliveryOutcome.valueOf(deliveryOutcome.name()));
                Assertions.assertThat(deliveryAttempt.getDetails()).isEqualTo(deliveryFailureDetails);
                Assertions.assertThat(deliveryAttempt.getHttpStatus()).isEqualTo(httpStatus);
                Assertions.assertThat(deliveryAttempt.getRetryCount()).isEqualTo(retryCount);
                Assertions.assertThat(deliveryAttempt.getReplayCount()).isEqualTo(replayCount);
                Assertions.assertThat(deliveryAttempt.getDeadLettered()).isEqualTo(terminal);
                Assertions.assertThat(exchange.getMessage().getHeaders()).containsExactlyEntriesOf(Map.of(KafkaConstants.KEY, "endpoint-1"));
            });
        }
        if (Objects.nonNull(expectedRetryTopic)) {
            Assertions.assertThat(retryMockEndpoint.getExchanges()).singleElement().satisfies(exchange -> {
                WebhookEvent retryWebhookEvent = exchange.getMessage().getBody(WebhookEvent.class);
                Assertions.assertThat(retryWebhookEvent.getEventId()).isEqualTo("event-1");
                Assertions.assertThat(retryWebhookEvent.getDeliveryAttemptCount()).isEqualTo(priorAttempts + 1);
                Assertions.assertThat(retryWebhookEvent.getRetryCount()).isEqualTo(retryCount + 1);
                Assertions.assertThat(exchange.getMessage().getHeaders()).containsExactlyInAnyOrderEntriesOf(Map.of(KafkaConstants.KEY, "endpoint-1", KafkaConstants.OVERRIDE_TOPIC, expectedRetryTopic));
            });
        } else {
            Assertions.assertThat(retryMockEndpoint.getExchanges()).isEmpty();
        }
        Mockito.verify(this.restComponent).sendWebhook(webhookEvent);
    }

    @ParameterizedTest
    @CsvSource({"webhook-events, order.created, -1,", "webhook-events, delivery.🚀, 0,", "webhook-events-retry-1m, order.é, 1, 1970-01-01T00:00:00Z", "webhook-events-retry-1m, order.created, 0,", "webhook-events-retry-1h, order.created, 4, 1970-01-01T00:01:00Z"})
    void commitsRejectedEnvelopesWithoutHttpOrPublication(String topic, String eventType, int priorAttempts, Instant nextEligibleAt) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes(topic);
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        WebhookEvent webhookEvent = new WebhookEvent("event-1", eventType, WebhookEnvelopeFixtures.TENANT_ID, WebhookEnvelopeFixtures.ENDPOINT_ID, Instant.EPOCH, ByteBuffer.wrap(new byte[]{1}), 0, nextEligibleAt, priorAttempts, 0, 0, null);
        this.startDeliveryRoutes(consumerRoute);

        Mockito.when(this.confluentAvroValueReader.readWebhookEvent(this.valueBytes)).thenReturn(webhookEvent);
        this.producerTemplate.sendBodyAndHeaders(INPUT, this.valueBytes, Map.of(KafkaConstants.MANUAL_COMMIT, kafkaManualCommit, KafkaConstants.TOPIC, topic));

        Mockito.verify(kafkaManualCommit).commit();
        Mockito.verifyNoInteractions(this.restComponent, this.endpointLifecycleRepository, this.endpointCircuitBreakerRepository);
        this.assertNoPublications();
    }

    @ParameterizedTest
    @CsvSource({"webhook-events, 0, 30, webhook-events-retry-1m, 30, false", "webhook-events-retry-1m, 1, 1500, webhook-events-retry-10m, 600, false", "webhook-events-retry-10m, 2, 86400, webhook-events-retry-1h, 3600, false", "webhook-events-retry-1h, 3, 30, webhook-events-retry-1m, 30, false", "webhook-events, 0, 30, webhook-events-retry-1m, 30, true", "webhook-events-retry-1h, 3, 7200, webhook-events-retry-1h, 3600, true"})
    void defersAnOpenEndpointWithoutHttpAndCommitsOnlyAfterPublication(String topic, int priorAttempts, long cooldownSeconds, String expectedTopic, long expectedWaitSeconds, boolean publicationFails) throws Exception {
        this.returnBreaker(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, DECIDED_AT.minusSeconds(1), DECIDED_AT.plusSeconds(cooldownSeconds)));

        this.assertDeferredWithoutHttp(topic, priorAttempts, expectedTopic, expectedWaitSeconds, publicationFails);
    }

    @ParameterizedTest
    @CsvSource({"webhook-events, 0, MANUALLY_DISABLED, false", "webhook-events-retry-1m, 1, AUTOMATICALLY_DISABLED, false", "webhook-events-retry-10m, 2, MANUALLY_DISABLED, false", "webhook-events-retry-1h, 3, AUTOMATICALLY_DISABLED, false", "webhook-events, 0, AUTOMATICALLY_DISABLED, true"})
    void defersADisabledEndpointWithoutHttpAndCommitsOnlyAfterPublication(String topic, int priorAttempts, EndpointLifecycleState endpointLifecycleState, boolean publicationFails) throws Exception {
        Mockito.when(this.endpointLifecycleRepository.findCurrent(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, endpointLifecycleState)));

        this.assertDeferredWithoutHttp(topic, priorAttempts, "webhook-events-retry-10m", 600, publicationFails);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerRepository);
    }

    @Test
    void defersUnconfirmedLifecycleStateWithoutHttpAndCommitsAfterPublication() throws Exception {
        Mockito.when(this.endpointLifecycleRepository.findCurrent(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("Endpoint lifecycle read failed"));

        this.assertDeferredWithoutHttp("webhook-events", 0, "webhook-events-retry-1m", 60, false);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerRepository);
    }

    // Another claim occupies the only slot for 30 seconds. A failed claim read defers for one minute.
    @ParameterizedTest
    @CsvSource({"webhook-events, 0, false, 30, false", "webhook-events-retry-10m, 2, false, 30, false", "webhook-events, 0, false, 30, true", "webhook-events, 0, true, 60, false", "webhook-events, 0, true, 60, true"})
    void defersAHalfOpenEndpointWithoutAConfirmedClaimAndCommitsOnlyAfterPublication(String topic, int priorAttempts, boolean claimReadFails, long expectedWaitSeconds, boolean publicationFails) throws Exception {
        this.returnBreaker(HALF_OPEN_ENDPOINT_CIRCUIT_BREAKER.withProbeClaims(List.of(EndpointProbeClaimFixtures.claim(9, DECIDED_AT.plusSeconds(30)))));
        if (claimReadFails) {
            Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("Endpoint circuit breaker persistence not confirmed"));
        }

        this.assertDeferredWithoutHttp(topic, priorAttempts, "webhook-events-retry-1m", expectedWaitSeconds, publicationFails);
        Mockito.verify(this.endpointCircuitBreakerRepository, Mockito.never()).replace(Mockito.any(), Mockito.anyLong());
    }

    @Test
    void sendsAHalfOpenProbeOnlyAfterItsConfirmedClaim() throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        Mockito.doReturn(DECIDED_AT).when(this.clock).instant();
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        this.returnBreaker(HALF_OPEN_ENDPOINT_CIRCUIT_BREAKER);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(1L))).thenReturn(true);
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        this.startDeliveryRoutes(consumerRoute);

        this.producerTemplate.sendBodyAndHeader(INPUT, framedValueBytes, KafkaConstants.MANUAL_COMMIT, kafkaManualCommit);

        InOrder inOrder = Mockito.inOrder(this.endpointCircuitBreakerRepository, this.restComponent, kafkaManualCommit);
        inOrder.verify(this.endpointCircuitBreakerRepository).findCurrentByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointCircuitBreakerRepository).findByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointCircuitBreakerRepository).replace(Mockito.any(), Mockito.eq(1L));
        inOrder.verify(this.restComponent).sendWebhook(Mockito.any(WebhookEvent.class));
        inOrder.verify(kafkaManualCommit).commit();
        inOrder.verifyNoMoreInteractions();
        Assertions.assertThat(this.camelContext.getEndpoint(ATTEMPT_OUTPUT, MockEndpoint.class).getExchanges()).hasSize(1);
    }

    @ParameterizedTest
    @EnumSource(DeliverableBreaker.class)
    void deliversOnceAfterOneBreakerReadWhenTheBreakerIsClosedAbsentOrUnreadable(DeliverableBreaker deliverableBreaker) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        Mockito.doReturn(DECIDED_AT).when(this.clock).instant();
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        switch (deliverableBreaker) {
            case ABSENT -> this.returnBreaker(null);
            case CLOSED -> this.returnBreaker(EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 2L, DECIDED_AT.minusSeconds(1)));
            case UNREADABLE -> Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("Endpoint circuit breaker read failed"));
        }
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        this.startDeliveryRoutes(consumerRoute);

        this.producerTemplate.sendBodyAndHeader(INPUT, framedValueBytes, KafkaConstants.MANUAL_COMMIT, kafkaManualCommit);

        InOrder inOrder = Mockito.inOrder(this.endpointCircuitBreakerRepository, this.restComponent, kafkaManualCommit);
        inOrder.verify(this.endpointCircuitBreakerRepository).findCurrentByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.restComponent).sendWebhook(Mockito.any(WebhookEvent.class));
        inOrder.verify(kafkaManualCommit).commit();
        inOrder.verifyNoMoreInteractions();
        Assertions.assertThat(this.camelContext.getEndpoint(ATTEMPT_OUTPUT, MockEndpoint.class).getExchanges()).hasSize(1);
    }

    @Test
    void doesNotReadLifecycleOrBreakerStateWhenTheEligibilityWaitIsInterrupted() throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events-retry-1m");
        Mockito.doReturn(DECIDED_AT).when(this.clock).instant();
        byte[] framedValueBytes = this.stubDeliverableRecord(1, DECIDED_AT.plusSeconds(60));
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        Map<String, Object> headers = Map.of(KafkaConstants.MANUAL_COMMIT, kafkaManualCommit, KafkaConstants.TOPIC, "webhook-events-retry-1m");
        this.startDeliveryRoutes(consumerRoute);

        Throwable throwable;
        boolean interrupted;
        try {
            // The wait fails at once, so a state read can only come from a check placed before it.
            Thread.currentThread().interrupt();
            throwable = Assertions.catchThrowable(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, framedValueBytes, headers));
        } finally {
            interrupted = Thread.interrupted();
        }

        Assertions.assertThat(throwable).cause().isExactlyInstanceOf(EligibilityWaitInterruptedException.class);
        Assertions.assertThat(interrupted).isTrue();
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository, this.endpointCircuitBreakerRepository, this.restComponent, kafkaManualCommit);
        this.assertNoPublications();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failsAnInterruptedBreakerReadWithoutHttpPublicationOrCommit(boolean readFails) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            if (readFails) {
                throw new IllegalStateException("Endpoint circuit breaker read failed");
            }
            return Optional.empty();
        });

        this.assertInterruptedWithoutHttpPublicationOrCommit(consumerRoute, framedValueBytes, CircuitBreakerReadInterruptedException.class);
    }

    @Test
    void failsAnInterruptedLifecycleReadWithoutHttpPublicationOrCommit() throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        Mockito.when(this.endpointLifecycleRepository.findCurrent(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Endpoint lifecycle read failed");
        });

        this.assertInterruptedWithoutHttpPublicationOrCommit(consumerRoute, framedValueBytes, EndpointLifecycleReadInterruptedException.class);
    }

    @ParameterizedTest
    @EnumSource(InterruptedClaimStep.class)
    void failsAnInterruptedClaimWithoutHttpPublicationOrCommit(InterruptedClaimStep interruptedClaimStep) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        Mockito.doReturn(DECIDED_AT).when(this.clock).instant();
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        this.returnBreaker(HALF_OPEN_ENDPOINT_CIRCUIT_BREAKER);
        if (Objects.equals(interruptedClaimStep, InterruptedClaimStep.FAILED_READ)) {
            Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
            });
        }
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(1L))).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            return Objects.equals(interruptedClaimStep, InterruptedClaimStep.APPLIED_WRITE);
        });

        this.assertInterruptedWithoutHttpPublicationOrCommit(consumerRoute, framedValueBytes, ProbeClaimInterruptedException.class);
    }

    @ParameterizedTest
    @CsvSource({"webhook-events, 0, false", "webhook-events, 0, true", "webhook-events-retry-1m, 1, false", "webhook-events-retry-1m, 1, true", "webhook-events-retry-10m, 2, false", "webhook-events-retry-10m, 2, true", "webhook-events-retry-1h, 3, false", "webhook-events-retry-1h, 3, true"})
    void rejectsInvalidCommitMetadataBeforeDecodeOrSideEffects(String topic, int priorAttempts, boolean wrongType) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes(topic);
        AdviceWith.adviceWith(this.camelContext, WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT, false, advice -> advice.weaveAddFirst().to(ELIGIBILITY_INPUT));
        MockEndpoint mockEndpoint = this.camelContext.getEndpoint(ELIGIBILITY_INPUT, MockEndpoint.class);
        mockEndpoint.whenAnyExchangeReceived(_ -> {
            throw new IllegalStateException("Invalid metadata reached retry eligibility");
        });
        Instant now = Instant.parse("2026-01-01T12:00:00Z");
        Mockito.doReturn(now).when(this.clock).instant();
        Instant nextEligibleAt = priorAttempts == 0 ? null : now.plusSeconds(60);
        byte[] framedValueBytes = this.stubDeliverableRecord(priorAttempts, nextEligibleAt);
        AtomicBoolean convertedHeader = new AtomicBoolean();
        KafkaManualCommit kafkaManualCommit = this.registerHeaderConverter(convertedHeader);
        Map<String, Object> headers = wrongType ? Map.of(KafkaConstants.TOPIC, topic, KafkaConstants.MANUAL_COMMIT, INVALID_HEADER) : Map.of(KafkaConstants.TOPIC, topic);
        this.startDeliveryRoutes(consumerRoute);

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, framedValueBytes, headers)).cause().isExactlyInstanceOf(IllegalStateException.class).hasMessage(EXPECTED_METADATA_ERROR).hasNoCause();
        Assertions.assertThat(convertedHeader).isFalse();
        Mockito.verifyNoInteractions(this.confluentAvroValueReader, this.restComponent, kafkaManualCommit);
        Assertions.assertThat(mockEndpoint.getExchanges()).isEmpty();
        this.assertNoPublications();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failsFinalCommitWhenTheIngressHandleIsRemovedOrReplaced(boolean wrongType) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        AdviceWith.adviceWith(this.camelContext, consumerRoute, false, advice -> advice.weaveByToUri(WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT).after().process(exchange -> {
            if (wrongType) {
                exchange.getMessage().setHeader(KafkaConstants.MANUAL_COMMIT, INVALID_HEADER);
            } else {
                exchange.getMessage().removeHeader(KafkaConstants.MANUAL_COMMIT);
            }
        }));
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        AtomicBoolean convertedHeader = new AtomicBoolean();
        KafkaManualCommit convertedKafkaManualCommit = this.registerHeaderConverter(convertedHeader);
        this.startDeliveryRoutes(consumerRoute);

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeader(INPUT, framedValueBytes, KafkaConstants.MANUAL_COMMIT, kafkaManualCommit)).cause().isExactlyInstanceOf(IllegalStateException.class).hasMessage(EXPECTED_METADATA_ERROR).hasNoCause();
        Mockito.verify(this.confluentAvroValueReader).readWebhookEvent(framedValueBytes);
        Mockito.verify(this.restComponent).sendWebhook(Mockito.any(WebhookEvent.class));
        Assertions.assertThat(this.camelContext.getEndpoint(ATTEMPT_OUTPUT, MockEndpoint.class).getExchanges()).hasSize(1);
        Assertions.assertThat(convertedHeader).isFalse();
        Mockito.verifyNoInteractions(kafkaManualCommit, convertedKafkaManualCommit);
    }

    @Test
    void commitsTheValidHandlePresentAtTheFinalStep() throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        KafkaManualCommit ingressKafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        KafkaManualCommit finalKafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        AdviceWith.adviceWith(this.camelContext, consumerRoute, false, advice -> advice.weaveByToUri(WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT).after().process(exchange -> exchange.getMessage().setHeader(KafkaConstants.MANUAL_COMMIT, finalKafkaManualCommit)));
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        this.startDeliveryRoutes(consumerRoute);

        this.producerTemplate.sendBodyAndHeader(INPUT, framedValueBytes, KafkaConstants.MANUAL_COMMIT, ingressKafkaManualCommit);

        Mockito.verify(finalKafkaManualCommit).commit();
        Mockito.verifyNoInteractions(ingressKafkaManualCommit);
    }

    @Test
    void propagatesDeliveryCommitFailureWithoutRetryingInTheRoute() throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes("webhook-events");
        byte[] framedValueBytes = this.stubDeliverableRecord(0, null);
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        IllegalStateException commitFailure = new IllegalStateException("delivery commit failed");
        Mockito.doThrow(commitFailure).when(kafkaManualCommit).commit();
        this.startDeliveryRoutes(consumerRoute);

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeader(INPUT, framedValueBytes, KafkaConstants.MANUAL_COMMIT, kafkaManualCommit)).cause().isSameAs(commitFailure);
        Mockito.verify(this.restComponent).sendWebhook(Mockito.any(WebhookEvent.class));
        Mockito.verify(kafkaManualCommit).commit();
        Assertions.assertThat(this.camelContext.getEndpoint(ATTEMPT_OUTPUT, MockEndpoint.class).getExchanges()).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"webhook-events", "webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h"})
    void leavesMalformedValuesUncommittedWithoutDeliveryOrPublication(String topic) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes(topic);
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        InvalidWebhookEnvelopeException exception = new InvalidWebhookEnvelopeException("Confluent Avro value framing is malformed");
        Mockito.when(this.confluentAvroValueReader.readWebhookEvent(this.valueBytes)).thenThrow(exception);
        this.startDeliveryRoutes(consumerRoute);

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, this.valueBytes, Map.of(KafkaConstants.MANUAL_COMMIT, kafkaManualCommit, KafkaConstants.TOPIC, topic))).hasRootCause(exception);
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository, this.restComponent, kafkaManualCommit);
        this.assertNoPublications();
    }

    private void assertDeferredWithoutHttp(String topic, int priorAttempts, String expectedTopic, long expectedWaitSeconds, boolean publicationFails) throws Exception {
        String consumerRoute = this.adviseDeliveryRoutes(topic);
        Mockito.doReturn(DECIDED_AT).when(this.clock).instant();
        byte[] framedValueBytes = this.stubDeliverableRecord(priorAttempts, priorAttempts == 0 ? null : DECIDED_AT);
        WebhookEvent webhookEvent = this.confluentAvroValueReader.readWebhookEvent(framedValueBytes);
        List<String> operations = new ArrayList<>();
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        Mockito.doAnswer(_ -> operations.add("commit")).when(kafkaManualCommit).commit();
        MockEndpoint deferralMockEndpoint = this.camelContext.getEndpoint(DEFERRAL_OUTPUT + expectedTopic, MockEndpoint.class);
        deferralMockEndpoint.whenAnyExchangeReceived(_ -> {
            operations.add("deferral");
            if (publicationFails) {
                throw new IllegalStateException("private broker detail");
            }
        });
        this.startDeliveryRoutes(consumerRoute);

        Map<String, Object> headers = Map.of(KafkaConstants.MANUAL_COMMIT, kafkaManualCommit, KafkaConstants.TOPIC, topic, KafkaConstants.KEY, "wrong-inbound-key");
        Throwable throwable = Assertions.catchThrowable(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, framedValueBytes, headers));

        if (publicationFails) {
            Assertions.assertThat(throwable).cause().isExactlyInstanceOf(IllegalStateException.class).hasMessage("Deferral publication failed [topic=" + expectedTopic + "]").hasNoCause();
            Assertions.assertThat(operations).containsExactly("deferral");
        } else {
            Assertions.assertThat(throwable).isNull();
            Assertions.assertThat(operations).containsExactly("deferral", "commit");
        }
        Assertions.assertThat(deferralMockEndpoint.getExchanges()).singleElement().satisfies(exchange -> {
            Assertions.assertThat(exchange.getMessage().getBody()).isEqualTo(WebhookEvent.newBuilder(webhookEvent).setNextEligibleAt(DECIDED_AT.plusSeconds(expectedWaitSeconds)).build());
            Assertions.assertThat(exchange.getMessage().getHeader(KafkaConstants.KEY)).isEqualTo(WebhookEnvelopeFixtures.ENDPOINT_ID);
        });
        Mockito.verifyNoInteractions(this.restComponent);
        for (String uri : List.of(ATTEMPT_OUTPUT, RETRY_OUTPUT, DEAD_LETTER_OUTPUT)) {
            Assertions.assertThat(this.camelContext.getEndpoint(uri, MockEndpoint.class).getExchanges()).isEmpty();
        }
    }

    private void assertInterruptedWithoutHttpPublicationOrCommit(String consumerRoute, byte[] framedValueBytes, Class<? extends RuntimeException> expectedExceptionType) throws Exception {
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        this.startDeliveryRoutes(consumerRoute);

        Throwable throwable;
        boolean interrupted;
        try {
            throwable = Assertions.catchThrowable(() -> this.producerTemplate.sendBodyAndHeader(INPUT, framedValueBytes, KafkaConstants.MANUAL_COMMIT, kafkaManualCommit));
        } finally {
            interrupted = Thread.interrupted();
        }

        Assertions.assertThat(throwable).cause().isExactlyInstanceOf(expectedExceptionType);
        Assertions.assertThat(interrupted).isTrue();
        Mockito.verifyNoInteractions(this.restComponent, kafkaManualCommit);
        this.assertNoPublications();
    }

    private byte[] stubDeliverableRecord(int priorAttempts, Instant nextEligibleAt) throws Exception {
        WebhookEvent webhookEvent = new WebhookEvent(WebhookEnvelopeFixtures.EVENT_ID, "order.created", WebhookEnvelopeFixtures.TENANT_ID, WebhookEnvelopeFixtures.ENDPOINT_ID, Instant.EPOCH, ByteBuffer.wrap(PAYLOAD.getBytes(StandardCharsets.UTF_8)), priorAttempts, nextEligibleAt, priorAttempts, 0, 0, null);
        byte[] framedValueBytes = WebhookEnvelopeFixtures.frame(17, WebhookEnvelopeFixtures.writeDatum(webhookEvent));
        Mockito.when(this.confluentAvroValueReader.readWebhookEvent(framedValueBytes)).thenReturn(webhookEvent);
        Mockito.when(this.restComponent.sendWebhook(webhookEvent)).thenReturn(new DeliveryAttemptResult(DeliveryOutcome.SUCCEEDED, 204, 1L, Instant.EPOCH, Instant.EPOCH, null));
        return framedValueBytes;
    }

    private void returnBreaker(@Nullable EndpointCircuitBreaker endpointCircuitBreaker) {
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.ofNullable(endpointCircuitBreaker));
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.ofNullable(endpointCircuitBreaker));
    }

    private KafkaManualCommit registerHeaderConverter(AtomicBoolean convertedHeader) {
        KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
        this.camelContext.getTypeConverterRegistry().addTypeConverter(KafkaManualCommit.class, String.class, new TypeConverterSupport() {
            @Override
            public <T> T convertTo(@NonNull Class<T> type, Exchange exchange, Object value) {
                convertedHeader.set(true);
                return type.cast(kafkaManualCommit);
            }
        });
        return kafkaManualCommit;
    }

    private void assertNoPublications() {
        for (String uri : List.of(ATTEMPT_OUTPUT, RETRY_OUTPUT, DEAD_LETTER_OUTPUT)) {
            Assertions.assertThat(this.camelContext.getEndpoint(uri, MockEndpoint.class).getExchanges()).isEmpty();
        }
        for (String retryTopic : RETRY_TOPICS) {
            Assertions.assertThat(this.camelContext.getEndpoint(DEFERRAL_OUTPUT + retryTopic, MockEndpoint.class).getExchanges()).isEmpty();
        }
    }

    private String adviseDeliveryRoutes(String topic) throws Exception {
        String consumerRoute = "kafka:" + topic + "?groupId=" + topic;
        AdviceWith.adviceWith(this.camelContext, consumerRoute, adviceWithRouteBuilder -> adviceWithRouteBuilder.replaceFromWith(INPUT));
        AdviceWith.adviceWith(this.camelContext, WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT, adviceWithRouteBuilder -> {
            adviceWithRouteBuilder.weaveByToUri("kafka:" + WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC).replace().to(ATTEMPT_OUTPUT);
            adviceWithRouteBuilder.weaveByToUri("kafka:webhook-events-retry-1m").replace().to(RETRY_OUTPUT);
            adviceWithRouteBuilder.interceptSendToEndpoint("kafka:webhook-events-dead-letter").skipSendToOriginalEndpoint().to(DEAD_LETTER_OUTPUT);
            for (String retryTopic : RETRY_TOPICS) {
                adviceWithRouteBuilder.interceptSendToEndpoint("kafka:" + retryTopic).skipSendToOriginalEndpoint().to(DEFERRAL_OUTPUT + retryTopic);
            }
        });
        return consumerRoute;
    }

    private void startDeliveryRoutes(String consumerRoute) throws Exception {
        this.camelContext.start();
        for (String routeId : List.of(WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT, WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT, WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT, consumerRoute)) {
            this.camelContext.getRouteController().startRoute(routeId);
        }
    }

    private enum DeliverableBreaker {
        ABSENT, CLOSED, UNREADABLE
    }

    private enum InterruptedClaimStep {
        FAILED_READ, LOST_WRITE, APPLIED_WRITE
    }

    private enum FailedPublication {
        NONE, ATTEMPT, RETRY, DEAD_LETTER
    }
}
