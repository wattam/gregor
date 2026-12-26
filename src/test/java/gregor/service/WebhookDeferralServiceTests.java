package gregor.service;

import gregor.avro.WebhookEvent;
import gregor.component.EndpointProbeRecorder;
import gregor.component.WebhookDeferralRecorder;
import gregor.component.WebhookEventPublisher;
import gregor.config.CircuitBreakerPropertiesFixtures;
import gregor.config.WebhookPropertiesFixtures;
import gregor.dto.DeferralReason;
import gregor.dto.RetryPublication;
import gregor.dto.WebhookDeferral;
import gregor.dto.WebhookRouteMessage;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import gregor.entity.EndpointProbeClaimFixtures;
import gregor.exception.CircuitBreakerReadInterruptedException;
import gregor.exception.EndpointLifecycleReadInterruptedException;
import gregor.exception.ProbeClaimInterruptedException;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointLifecycleRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

class WebhookDeferralServiceTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final Instant OPENED_AT = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant DECIDED_AT = Instant.parse("2026-01-01T12:00:00Z");
    private static final Instant OPEN_UNTIL = Instant.parse("2026-01-01T12:00:30Z");
    private static final WebhookEvent INITIAL_WEBHOOK_EVENT = event(0, 0, 0, 0, null, null);

    private final EndpointLifecycleRepository endpointLifecycleRepository = Mockito.mock(EndpointLifecycleRepository.class);
    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = Mockito.mock(EndpointCircuitBreakerRepository.class);
    private final WebhookEventPublisher webhookEventPublisher = Mockito.mock(WebhookEventPublisher.class);
    private final WebhookDeferralRecorder webhookDeferralRecorder = Mockito.mock(WebhookDeferralRecorder.class);
    private final EndpointProbeRecorder endpointProbeRecorder = Mockito.mock(EndpointProbeRecorder.class);
    private final Clock clock = Mockito.mock(Clock.class);
    private final WebhookDeferralService webhookDeferralService = new WebhookDeferralService(this.endpointLifecycleRepository, this.endpointCircuitBreakerRepository, new EndpointProbeClaimService(this.endpointCircuitBreakerRepository, this.endpointProbeRecorder, CircuitBreakerPropertiesFixtures.create(), WebhookPropertiesFixtures.create(), this.clock), this.webhookEventPublisher, this.webhookDeferralRecorder, this.clock);

    @AfterEach
    void clearInterruption() {
        Thread.interrupted();
    }

    @ParameterizedTest
    @MethodSource("remainingTimes")
    void selectsTheTopicAndEligibilityFromTheRemainingCooldown(Instant openUntil, String expectedTopic, Instant expectedNextEligibleAt) {
        this.returnBreaker(openUntil);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        this.assertDeferred(expectedTopic, expectedNextEligibleAt);
        this.verifyOneCurrentRead();
    }

    @ParameterizedTest
    @MethodSource("remainingTimes")
    void selectsTheTopicAndEligibilityFromTheSlotExpiry(Instant expiresAt, String expectedTopic, Instant expectedNextEligibleAt) {
        this.returnBlockedHalfOpenBreaker(expiresAt);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        this.assertDeferred(expectedTopic, expectedNextEligibleAt);
        Mockito.verifyNoInteractions(this.endpointProbeRecorder, this.webhookDeferralRecorder);
    }

    private static Stream<Arguments> remainingTimes() {
        return Stream.of(Arguments.of("2026-01-02T00:00:00Z", "webhook-events-retry-1h", "2026-01-01T13:00:00Z"), Arguments.of("2026-01-01T13:00:00.001Z", "webhook-events-retry-1h", "2026-01-01T13:00:00Z"), Arguments.of("2026-01-01T13:00:00Z", "webhook-events-retry-1h", "2026-01-01T13:00:00Z"), Arguments.of("2026-01-01T12:59:59.999Z", "webhook-events-retry-10m", "2026-01-01T12:10:00Z"), Arguments.of("2026-01-01T12:25:00Z", "webhook-events-retry-10m", "2026-01-01T12:10:00Z"), Arguments.of("2026-01-01T12:10:00Z", "webhook-events-retry-10m", "2026-01-01T12:10:00Z"), Arguments.of("2026-01-01T12:09:59.999Z", "webhook-events-retry-1m", "2026-01-01T12:01:00Z"), Arguments.of("2026-01-01T12:01:00Z", "webhook-events-retry-1m", "2026-01-01T12:01:00Z"), Arguments.of("2026-01-01T12:00:59.999Z", "webhook-events-retry-1m", "2026-01-01T12:00:59.999Z"), Arguments.of("2026-01-01T12:00:00.001Z", "webhook-events-retry-1m", "2026-01-01T12:00:00.001Z"));
    }

    @ParameterizedTest
    @CsvSource({"2026-01-01T13:00:00.001Z, webhook-events-retry-1h, 2026-01-01T13:00:00Z", "2026-01-01T13:00:00Z, webhook-events-retry-10m, 2026-01-01T12:10:00Z", "2026-01-01T12:10:00.001Z, webhook-events-retry-10m, 2026-01-01T12:10:00Z", "2026-01-01T12:01:00.001Z, webhook-events-retry-1m, 2026-01-01T12:01:00Z", "2026-01-01T12:01:00Z, webhook-events-retry-1m, 2026-01-01T12:01:00Z"})
    void keepsMillisecondEligibilityWithinTheCooldownForASubMillisecondClock(Instant openUntil, String expectedTopic, Instant expectedNextEligibleAt) {
        this.returnBreaker(openUntil);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT.plusNanos(999_999));

        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).hasValueSatisfying(webhookDeferral -> {
            RetryPublication retryPublication = webhookDeferral.retryPublication();
            Assertions.assertThat(retryPublication.topic()).isEqualTo(expectedTopic);
            Assertions.assertThat(retryPublication.webhookEvent().getNextEligibleAt()).isEqualTo(expectedNextEligibleAt).isBeforeOrEqualTo(openUntil);
        });
    }

    @Test
    void readsTheClockOnceBeforeTheLifecycleAndBreakerReads() {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL.minusMillis(1), OPEN_UNTIL.plusSeconds(60));

        this.assertDeferred("webhook-events-retry-1m", OPEN_UNTIL);

        InOrder inOrder = Mockito.inOrder(this.clock, this.endpointLifecycleRepository, this.endpointCircuitBreakerRepository);
        inOrder.verify(this.clock).instant();
        inOrder.verify(this.endpointLifecycleRepository).findCurrent(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointCircuitBreakerRepository).findCurrentByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verifyNoMoreInteractions();
        Mockito.verify(this.clock).instant();
    }

    @ParameterizedTest
    @ValueSource(strings = {"2026-01-01T12:00:30Z", "2026-01-01T12:00:30.001Z", "2026-01-02T12:00:00Z"})
    void deliversAHalfOpenEndpointWithAConfirmedClaim(Instant now) {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(now);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(1L))).thenReturn(true);

        this.assertDelivered();

        Mockito.verify(this.endpointCircuitBreakerRepository).replace(Mockito.any(), Mockito.eq(1L));
        Mockito.verify(this.endpointProbeRecorder).recordConfirmedClaim(INITIAL_WEBHOOK_EVENT);
    }

    // The claim is made at openUntil and expires one minute later.
    @Test
    void usesThePassedExpiryOfAConfirmedClaimThatIsTooLateToSend() {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL, OPEN_UNTIL, OPEN_UNTIL.plusSeconds(90));
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(1L))).thenReturn(true);

        this.assertDeferred("webhook-events-retry-1m", Instant.parse("2026-01-01T12:01:30Z"));
    }

    @Test
    void defersAnUnconfirmedClaimForOneMinuteInsteadOfDeliveringAsClosed() {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("Endpoint circuit breaker persistence not confirmed"));
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL, OPEN_UNTIL.plusSeconds(2));

        this.assertDeferred("webhook-events-retry-1m", Instant.parse("2026-01-01T12:01:32Z"));

        Mockito.verify(this.endpointProbeRecorder).recordUnconfirmedClaim(INITIAL_WEBHOOK_EVENT);
        Mockito.verifyNoMoreInteractions(this.endpointProbeRecorder);
        Mockito.verifyNoInteractions(this.webhookDeferralRecorder);
    }

    @Test
    void defersUnderTheOpenRulesWhenTheBreakerReopensBeforeTheClaim() {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 2L, OPEN_UNTIL, OPEN_UNTIL.plusSeconds(600))));
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL);

        this.assertDeferred("webhook-events-retry-10m", Instant.parse("2026-01-01T12:10:30Z"));

        Mockito.verifyNoInteractions(this.endpointProbeRecorder);
    }

    @Test
    void failsAnInterruptedClaimWithoutAnUnreadableReport() {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
        });

        Throwable throwable = Assertions.catchThrowable(() -> this.plan(INITIAL_WEBHOOK_EVENT));
        boolean interrupted = Thread.interrupted();

        Assertions.assertThat(throwable).isExactlyInstanceOf(ProbeClaimInterruptedException.class);
        Assertions.assertThat(interrupted).isTrue();
        Mockito.verifyNoInteractions(this.webhookEventPublisher, this.webhookDeferralRecorder, this.endpointProbeRecorder);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deliversAnEndpointWithoutABreakerRowOrWithAClosedBreaker(boolean stored) {
        Optional<EndpointCircuitBreaker> endpointCircuitBreaker = stored ? Optional.of(EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 2L, OPENED_AT)) : Optional.empty();
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenReturn(endpointCircuitBreaker);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        this.assertDelivered();
        this.verifyOneCurrentRead();
    }

    @ParameterizedTest
    @CsvSource({"false, 0, 0, 0, 0, , ", "false, 1, 1, 0, 0, 2026-01-01T11:59:00Z, ", "false, 3, 3, 0, 0, 2026-01-01T11:59:00Z, ", "false, 0, 4, 1, 4, , 00000000-0000-0000-0000-000000000077", "false, 2, 6, 1, 4, 2026-01-01T11:59:00Z, 00000000-0000-0000-0000-000000000077", "true, 0, 0, 0, 0, , ", "true, 3, 3, 0, 0, 2026-01-01T11:59:00Z, ", "true, 0, 4, 1, 4, , 00000000-0000-0000-0000-000000000077"})
    void changesOnlyTheEligibilityOfInitialRetriedAndReplayedEvents(boolean halfOpen, int retryCount, int deliveryAttemptCount, int replayCount, int generationStartAttemptCount, Instant nextEligibleAt, String replayCommandId) {
        Instant deferredUntil = Instant.parse("2026-01-01T12:00:30Z");
        if (halfOpen) {
            this.returnBlockedHalfOpenBreaker(deferredUntil);
        } else {
            this.returnBreaker(deferredUntil);
        }
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        Optional<WebhookDeferral> webhookDeferral = this.plan(event(retryCount, deliveryAttemptCount, replayCount, generationStartAttemptCount, nextEligibleAt, replayCommandId));

        Assertions.assertThat(webhookDeferral).contains(new WebhookDeferral(DeferralReason.CIRCUIT_BREAKER, new RetryPublication("webhook-events-retry-1m", event(retryCount, deliveryAttemptCount, replayCount, generationStartAttemptCount, deferredUntil, replayCommandId))));
    }

    @Test
    void deliversOnceWithOneReportWhenTheBreakerReadFails() {
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("Endpoint circuit breaker read failed"));
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).isEmpty();

        Mockito.verify(this.endpointCircuitBreakerRepository).findCurrentByKey(ENDPOINT_HEALTH_KEY);
        Mockito.verify(this.webhookDeferralRecorder).recordUnreadableState(INITIAL_WEBHOOK_EVENT);
        Mockito.verifyNoMoreInteractions(this.endpointCircuitBreakerRepository, this.webhookDeferralRecorder);
    }

    @ParameterizedTest
    @CsvSource({"tenant-1, 00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-000000000001, endpoint-1", "'', 00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-000000000001, 0-0-0-0-2"})
    void deliversWithOneReportAndWithoutAReadForAnIdentityThatIsNotAUuid(String tenantId, String endpointId) {
        WebhookEvent webhookEvent = WebhookEvent.newBuilder(INITIAL_WEBHOOK_EVENT).setTenantId(tenantId).setEndpointId(endpointId).build();
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        Assertions.assertThat(this.plan(webhookEvent)).isEmpty();

        Mockito.verify(this.webhookDeferralRecorder).recordUnreadableState(webhookEvent);
        Mockito.verifyNoMoreInteractions(this.webhookDeferralRecorder);
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository, this.endpointCircuitBreakerRepository);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failsAnInterruptedReadWithoutAReport(boolean readFails) {
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            if (readFails) {
                throw new IllegalStateException("Endpoint circuit breaker read failed");
            }
            return Optional.of(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, OPENED_AT, OPEN_UNTIL));
        });

        this.assertInterrupted(INITIAL_WEBHOOK_EVENT, CircuitBreakerReadInterruptedException.class, "Circuit breaker read was interrupted");
    }

    @Test
    void failsAnInterruptedDeliveryWithoutAReportForAnIdentityThatIsNotAUuid() {
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);
        Thread.currentThread().interrupt();

        this.assertInterrupted(WebhookEvent.newBuilder(INITIAL_WEBHOOK_EVENT).setEndpointId("endpoint-1").build(), CircuitBreakerReadInterruptedException.class, "Circuit breaker read was interrupted");
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void failsAnInterruptedLifecycleReadWithoutAReportOrABreakerRead(boolean interruptedBeforeRead, boolean readFails) {
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);
        Mockito.when(this.endpointLifecycleRepository.findCurrent(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
            if (!interruptedBeforeRead) {
                Thread.currentThread().interrupt();
            }
            if (readFails) {
                throw new IllegalStateException("Endpoint lifecycle read failed");
            }
            return Optional.of(EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED));
        });
        if (interruptedBeforeRead) {
            Thread.currentThread().interrupt();
        }

        this.assertInterrupted(INITIAL_WEBHOOK_EVENT, EndpointLifecycleReadInterruptedException.class, "Endpoint lifecycle read was interrupted");
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerRepository);
    }

    // The clock has a sub-millisecond part, so each eligibility shows the truncation.
    @ParameterizedTest
    @CsvSource({"MANUALLY_DISABLED, 0, 0, 0, 0, , ", "AUTOMATICALLY_DISABLED, 3, 3, 0, 0, 2026-01-01T11:59:00Z, ", "MANUALLY_DISABLED, 0, 4, 1, 4, , 00000000-0000-0000-0000-000000000077"})
    void defersADisabledEndpointForTenMinutesWithoutABreakerRead(EndpointLifecycleState endpointLifecycleState, int retryCount, int deliveryAttemptCount, int replayCount, int generationStartAttemptCount, Instant nextEligibleAt, String replayCommandId) {
        this.returnLifecycleState(endpointLifecycleState);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT.plusNanos(123_999_999));

        Assertions.assertThat(this.plan(event(retryCount, deliveryAttemptCount, replayCount, generationStartAttemptCount, nextEligibleAt, replayCommandId))).contains(new WebhookDeferral(DeferralReason.ENDPOINT_DISABLED, new RetryPublication("webhook-events-retry-10m", event(retryCount, deliveryAttemptCount, replayCount, generationStartAttemptCount, Instant.parse("2026-01-01T12:10:00.123Z"), replayCommandId))));

        Mockito.verify(this.clock).instant();
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerRepository, this.endpointProbeRecorder, this.webhookDeferralRecorder);
    }

    @Test
    void defersUnconfirmedLifecycleStateForOneMinuteWithOneReportAndWithoutABreakerRead() {
        WebhookEvent webhookEvent = event(2, 6, 1, 4, Instant.parse("2026-01-01T11:59:00Z"), "00000000-0000-0000-0000-000000000077");
        Mockito.when(this.endpointLifecycleRepository.findCurrent(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("Endpoint lifecycle read failed"));
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT.plusNanos(123_999_999));

        Assertions.assertThat(this.plan(webhookEvent)).contains(new WebhookDeferral(DeferralReason.LIFECYCLE_UNCONFIRMED, new RetryPublication("webhook-events-retry-1m", WebhookEvent.newBuilder(webhookEvent).setNextEligibleAt(Instant.parse("2026-01-01T12:01:00.123Z")).build())));

        Mockito.verify(this.clock).instant();
        Mockito.verify(this.webhookDeferralRecorder).recordUnconfirmedLifecycle(webhookEvent);
        Mockito.verifyNoMoreInteractions(this.webhookDeferralRecorder);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerRepository, this.endpointProbeRecorder);
    }

    // The other breaker tests cover an endpoint without a lifecycle record.
    @ParameterizedTest
    @EnumSource(names = {"ENABLED", "RECOVERING"})
    void appliesTheBreakerRulesWhenLifecycleStatePermitsDelivery(EndpointLifecycleState endpointLifecycleState) {
        this.returnLifecycleState(endpointLifecycleState);
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        this.assertDeferred("webhook-events-retry-1m", OPEN_UNTIL);
        this.verifyOneCurrentRead();
    }

    @Test
    void recordsADeferralAfterItsPublication() {
        WebhookDeferral webhookDeferral = new WebhookDeferral(DeferralReason.ENDPOINT_DISABLED, new RetryPublication("webhook-events-retry-10m", INITIAL_WEBHOOK_EVENT));

        this.webhookDeferralService.publishDeferral(webhookDeferral);

        InOrder inOrder = Mockito.inOrder(this.webhookEventPublisher, this.webhookDeferralRecorder);
        inOrder.verify(this.webhookEventPublisher).publish("webhook-events-retry-10m", INITIAL_WEBHOOK_EVENT);
        inOrder.verify(this.webhookDeferralRecorder).recordDeferral(webhookDeferral);
        inOrder.verifyNoMoreInteractions();
    }

    @Test
    void reportsAFailedPublicationWithoutItsCauseOrARecord() {
        Mockito.doThrow(new IllegalStateException("private broker detail")).when(this.webhookEventPublisher).publish("webhook-events-retry-1h", INITIAL_WEBHOOK_EVENT);

        Assertions.assertThatThrownBy(() -> this.webhookDeferralService.publishDeferral(new WebhookDeferral(DeferralReason.CIRCUIT_BREAKER, new RetryPublication("webhook-events-retry-1h", INITIAL_WEBHOOK_EVENT)))).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Deferral publication failed [topic=webhook-events-retry-1h]").hasNoCause();

        Mockito.verifyNoInteractions(this.webhookDeferralRecorder);
    }

    private void assertDelivered() {
        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).isEmpty();
        Mockito.verifyNoInteractions(this.webhookEventPublisher, this.webhookDeferralRecorder);
    }

    private Optional<WebhookDeferral> plan(WebhookEvent webhookEvent) {
        return this.webhookDeferralService.planDeferral(new WebhookRouteMessage(webhookEvent, null));
    }

    private void assertDeferred(String expectedTopic, Instant expectedNextEligibleAt) {
        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).contains(new WebhookDeferral(DeferralReason.CIRCUIT_BREAKER, new RetryPublication(expectedTopic, WebhookEvent.newBuilder(INITIAL_WEBHOOK_EVENT).setNextEligibleAt(expectedNextEligibleAt).build())));
    }

    private void assertInterrupted(WebhookEvent webhookEvent, Class<? extends RuntimeException> expectedExceptionType, String expectedMessage) {
        Throwable throwable = Assertions.catchThrowable(() -> this.plan(webhookEvent));
        boolean interrupted = Thread.interrupted();

        Assertions.assertThat(throwable).isExactlyInstanceOf(expectedExceptionType).hasMessage(expectedMessage).hasNoCause();
        Assertions.assertThat(interrupted).isTrue();
        Mockito.verifyNoInteractions(this.webhookEventPublisher, this.webhookDeferralRecorder);
    }

    // A claim would read and write the breaker again.
    private void verifyOneCurrentRead() {
        Mockito.verify(this.endpointCircuitBreakerRepository).findCurrentByKey(ENDPOINT_HEALTH_KEY);
        Mockito.verifyNoMoreInteractions(this.endpointCircuitBreakerRepository);
    }

    private void returnLifecycleState(EndpointLifecycleState endpointLifecycleState) {
        Mockito.when(this.endpointLifecycleRepository.findCurrent(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, endpointLifecycleState)));
    }

    private void returnBreaker(Instant openUntil) {
        this.returnBreaker(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, OPENED_AT, openUntil));
    }

    // One claim of another event occupies the only slot.
    private void returnBlockedHalfOpenBreaker(Instant expiresAt) {
        this.returnBreaker(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, OPENED_AT, DECIDED_AT).withProbeClaims(List.of(EndpointProbeClaimFixtures.claim(9, expiresAt))));
    }

    private void returnBreaker(EndpointCircuitBreaker endpointCircuitBreaker) {
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(endpointCircuitBreaker));
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(endpointCircuitBreaker));
    }

    private static WebhookEvent event(int retryCount, int deliveryAttemptCount, int replayCount, int generationStartAttemptCount, Instant nextEligibleAt, String replayCommandId) {
        return new WebhookEvent("00000000-0000-0000-0000-000000000003", "order.created", ENDPOINT_HEALTH_KEY.tenantId().toString(), ENDPOINT_HEALTH_KEY.endpointId().toString(), Instant.parse("2026-01-01T11:00:00Z"), ByteBuffer.wrap(new byte[]{0, -1, 10, 32}), retryCount, nextEligibleAt, deliveryAttemptCount, replayCount, generationStartAttemptCount, replayCommandId);
    }
}
