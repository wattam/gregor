package gregor.service;

import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.EndpointProbeRecorder;
import gregor.component.MeterRegistryFixtures;
import gregor.config.CircuitBreakerPropertiesFixtures;
import gregor.config.WebhookPropertiesFixtures;
import gregor.config.properties.CircuitBreakerProperties;
import gregor.dto.DeferralTarget;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointProbeClaim;
import gregor.entity.EndpointProbeClaimFixtures;
import gregor.exception.ProbeClaimInterruptedException;
import gregor.repository.EndpointCircuitBreakerRepository;
import lombok.RequiredArgsConstructor;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.stubbing.OngoingStubbing;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

class EndpointProbeClaimServiceTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final Instant OPENED_AT = Instant.parse("2026-01-01T12:00:00Z");
    private static final Instant OPEN_UNTIL = Instant.parse("2026-01-01T12:01:00Z");
    // The default hold is one minute, so a claim made at openUntil expires here.
    private static final Instant EXPIRES_AT = Instant.parse("2026-01-01T12:02:00Z");
    private static final EndpointCircuitBreaker STORED_ENDPOINT_CIRCUIT_BREAKER = EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 7L, OPENED_AT, OPEN_UNTIL);
    // Four earlier attempts make this the fifth attempt.
    private static final WebhookEvent WEBHOOK_EVENT = WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 2, null);

    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = Mockito.mock(EndpointCircuitBreakerRepository.class);
    private final EndpointProbeRecorder endpointProbeRecorder = Mockito.mock(EndpointProbeRecorder.class);
    private final Clock clock = Mockito.mock(Clock.class);

    @AfterEach
    void clearInterruption() {
        Thread.interrupted();
    }

    @Test
    void claimsAFreeSlotOnTheRevisionThatWasReadWithoutChangingTheBreakerState() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(true);

        Assertions.assertThat(this.claim(1)).isEmpty();

        EndpointCircuitBreaker claimedEndpointCircuitBreaker = this.captureReplacement(7L);
        Assertions.assertThat(claimedEndpointCircuitBreaker.withProbeClaims(List.of())).isEqualTo(STORED_ENDPOINT_CIRCUIT_BREAKER.withRevision(8L));
        Assertions.assertThat(claimedEndpointCircuitBreaker.probeClaims()).singleElement().satisfies(endpointProbeClaim -> {
            Assertions.assertThat(endpointProbeClaim.claimToken()).isNotNull();
            Assertions.assertThat(endpointProbeClaim).isEqualTo(new EndpointProbeClaim("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", 2, 5, endpointProbeClaim.claimToken(), EXPIRES_AT));
        });
        this.verifyCalls(1, 1);
        this.verifyRecording(1, 0);
    }

    @Test
    void usesTheResponseTimeoutWithItsMarginForAShortCooldown() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(true);

        Assertions.assertThat(this.claim(CircuitBreakerPropertiesFixtures.withCooldown(Duration.ofSeconds(1)), this.endpointProbeRecorder, WEBHOOK_EVENT)).isEmpty();

        Assertions.assertThat(this.captureReplacement(7L).probeClaims()).extracting(EndpointProbeClaim::expiresAt).containsExactly(Instant.parse("2026-01-01T12:01:10Z"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "event-1", "0-0-0-0-3"})
    void claimsWithTheExactEventId(String eventId) {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(true);

        Assertions.assertThat(this.claim(CircuitBreakerPropertiesFixtures.create(), this.endpointProbeRecorder, WebhookEvent.newBuilder(WEBHOOK_EVENT).setEventId(eventId).build())).isEmpty();

        Assertions.assertThat(this.captureReplacement(7L).probeClaims()).extracting(EndpointProbeClaim::eventId).containsExactly(eventId);
    }

    @Test
    void usesAnotherTokenForEachInvocation() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(true);

        this.claim(1);
        this.claim(1);

        ArgumentCaptor<EndpointCircuitBreaker> argumentCaptor = ArgumentCaptor.forClass(EndpointCircuitBreaker.class);
        Mockito.verify(this.endpointCircuitBreakerRepository, Mockito.times(2)).replace(argumentCaptor.capture(), Mockito.eq(7L));
        Assertions.assertThat(argumentCaptor.getAllValues()).extracting(endpointCircuitBreaker -> endpointCircuitBreaker.probeClaims().getFirst().claimToken()).doesNotHaveDuplicates();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deliversWithoutAClaimWhenTheBreakerIsClosedOrAbsent(boolean stored) {
        EndpointCircuitBreaker closedEndpointCircuitBreaker = EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 8L, OPEN_UNTIL).withProbeClaims(List.of(EndpointProbeClaimFixtures.claim(1, EXPIRES_AT)));
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(stored ? Optional.of(closedEndpointCircuitBreaker) : Optional.empty());
        this.returnTimes(OPEN_UNTIL);

        Assertions.assertThat(this.claim(1)).isEmpty();

        this.verifyCalls(1, 0);
        this.verifyRecording(0, 0);
    }

    @Test
    void defersUntilOpenUntilWhenTheBreakerIsOpenAgain() {
        Instant readAt = OPEN_UNTIL.minusMillis(1);
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(readAt);

        Assertions.assertThat(this.claim(1)).contains(new DeferralTarget(readAt, OPEN_UNTIL));

        this.verifyCalls(1, 0);
        this.verifyRecording(0, 0);
    }

    @Test
    void defersUntilOpenUntilWhenTheReopenedRowHoldsItsOwnClaim() {
        Instant reopenedUntil = OPEN_UNTIL.plusSeconds(61);
        AtomicReference<EndpointCircuitBreaker> storedEndpointCircuitBreakerReference = this.loseTheResultOfAnAppliedWrite();
        this.returnTimes(OPEN_UNTIL, OPEN_UNTIL.plusSeconds(2));
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY))
                .thenReturn(Optional.of(STORED_ENDPOINT_CIRCUIT_BREAKER))
                .thenAnswer(_ -> Optional.of(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 9L, OPEN_UNTIL.plusSeconds(1), reopenedUntil).withProbeClaims(storedEndpointCircuitBreakerReference.get().probeClaims())));

        Assertions.assertThat(this.claim(1)).contains(new DeferralTarget(OPEN_UNTIL.plusSeconds(2), reopenedUntil));

        this.verifyCalls(2, 1);
        this.verifyRecording(0, 0);
    }

    @Test
    void confirmsAnAppliedWriteWithALostResultByItsTokenWithoutASecondClaim() {
        AtomicReference<EndpointCircuitBreaker> storedEndpointCircuitBreakerReference = this.loseTheResultOfAnAppliedWrite();
        this.returnTimes(OPEN_UNTIL);

        Assertions.assertThat(this.claim(1)).isEmpty();

        Assertions.assertThat(storedEndpointCircuitBreakerReference.get().probeClaims()).hasSize(1);
        this.verifyCalls(2, 1);
        this.verifyRecording(1, 0);
    }

    // The claim expires at 12:02:00 and the response timeout is five seconds.
    @ParameterizedTest
    @CsvSource({"2026-01-01T12:01:54Z, true", "2026-01-01T12:01:54.001Z, false", "2026-01-01T12:02:00Z, false", "2026-01-01T12:02:30Z, false"})
    void sendsAClaimConfirmedByItsTokenOnlyWithEnoughRemainingHold(Instant checkedAt, boolean sendable) {
        this.loseTheResultOfAnAppliedWrite();
        this.returnTimes(OPEN_UNTIL, OPEN_UNTIL.plusSeconds(2), checkedAt);

        Assertions.assertThat(this.claim(1)).isEqualTo(sendable ? Optional.empty() : Optional.of(new DeferralTarget(checkedAt, EXPIRES_AT)));

        this.verifyCalls(2, 1);
        this.verifyRecording(1, 0);
    }

    @Test
    void failsAClaimConfirmedByItsTokenWhenInterruptedAtTheSendCheck() {
        this.loseTheResultOfAnAppliedWrite();
        // Each of the two cycles takes one reading. The third reading is the send check.
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL, OPEN_UNTIL).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            return OPEN_UNTIL;
        });

        Throwable throwable = Assertions.catchThrowable(() -> this.claim(1));
        boolean interrupted = Thread.interrupted();

        Assertions.assertThat(throwable).isExactlyInstanceOf(ProbeClaimInterruptedException.class);
        Assertions.assertThat(interrupted).isTrue();
        this.verifyCalls(2, 1);
        this.verifyRecording(1, 0);
    }

    @Test
    void claimsOnTheNewRevisionAfterALostWrite() {
        EndpointProbeClaim otherEndpointProbeClaim = EndpointProbeClaimFixtures.claim(1, EXPIRES_AT);
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER, STORED_ENDPOINT_CIRCUIT_BREAKER.withRevision(8L).withProbeClaims(List.of(otherEndpointProbeClaim)));
        this.returnTimes(OPEN_UNTIL, OPEN_UNTIL.plusSeconds(3));
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(8L))).thenReturn(true);

        Assertions.assertThat(this.claim(2)).isEmpty();

        EndpointCircuitBreaker claimedEndpointCircuitBreaker = this.captureReplacement(8L);
        Assertions.assertThat(claimedEndpointCircuitBreaker.revision()).isEqualTo(9L);
        Assertions.assertThat(claimedEndpointCircuitBreaker.probeClaims()).hasSize(2).first().isEqualTo(otherEndpointProbeClaim);
        Assertions.assertThat(claimedEndpointCircuitBreaker.probeClaims().getLast().expiresAt()).isEqualTo(EXPIRES_AT.plusSeconds(3));
        this.verifyCalls(2, 2);
        this.verifyRecording(1, 0);
    }

    @Test
    void defersWhenAnotherClaimTakesTheLastSlotFirst() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER, STORED_ENDPOINT_CIRCUIT_BREAKER.withRevision(8L).withProbeClaims(List.of(EndpointProbeClaimFixtures.claim(1, EXPIRES_AT))));
        this.returnTimes(OPEN_UNTIL, OPEN_UNTIL.plusSeconds(3));

        Assertions.assertThat(this.claim(1)).contains(new DeferralTarget(OPEN_UNTIL.plusSeconds(3), EXPIRES_AT));

        this.verifyCalls(2, 1);
        this.verifyRecording(0, 0);
    }

    @Test
    void defersUntilTheBlockingExpiryUnderALoweredLimit() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER.withProbeClaims(List.of(
                EndpointProbeClaimFixtures.claim(1, Instant.parse("2026-01-01T12:01:10Z")),
                EndpointProbeClaimFixtures.claim(2, Instant.parse("2026-01-01T12:01:20Z")),
                EndpointProbeClaimFixtures.claim(3, Instant.parse("2026-01-01T12:01:30Z"))
        )));
        this.returnTimes(OPEN_UNTIL);

        Assertions.assertThat(this.claim(1)).contains(new DeferralTarget(OPEN_UNTIL, Instant.parse("2026-01-01T12:01:30Z")));

        this.verifyCalls(1, 0);
        this.verifyRecording(0, 0);
    }

    @Test
    void defersTheSameLogicalAttemptOfAnotherInvocationThenReplacesItsExpiredClaim() {
        Instant earlierExpiresAt = OPEN_UNTIL.plusSeconds(10);
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER.withProbeClaims(List.of(new EndpointProbeClaim(WebhookEnvelopeFixtures.EVENT_ID, 2, 5, new UUID(1L, 1L), earlierExpiresAt))));
        this.returnTimes(OPEN_UNTIL, earlierExpiresAt);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(true);

        Assertions.assertThat(this.claim(3)).contains(new DeferralTarget(OPEN_UNTIL, earlierExpiresAt));
        this.verifyCalls(1, 0);

        Assertions.assertThat(this.claim(3)).isEmpty();
        Assertions.assertThat(this.captureReplacement(7L).probeClaims()).extracting(EndpointProbeClaim::expiresAt).containsExactly(earlierExpiresAt.plusSeconds(60));
        this.verifyRecording(1, 0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void leavesTheClaimUnconfirmedAfterAFailedReadWithoutAnotherCycle(boolean afterAnUnknownWrite) {
        IllegalStateException exception = new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
        Instant endedAt = OPEN_UNTIL.plusSeconds(4);
        if (afterAnUnknownWrite) {
            Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(STORED_ENDPOINT_CIRCUIT_BREAKER)).thenThrow(exception);
            this.returnTimes(OPEN_UNTIL, endedAt);
        } else {
            Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenThrow(exception);
            this.returnTimes(endedAt);
        }

        Assertions.assertThat(this.claim(1)).contains(new DeferralTarget(endedAt, endedAt.plusSeconds(60)));

        this.verifyCalls(afterAnUnknownWrite ? 2 : 1, afterAnUnknownWrite ? 1 : 0);
        this.verifyRecording(0, 1);
    }

    @Test
    void leavesTheClaimUnconfirmedAfterTenLostWrites() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.advanceTheClockOneMillisecondForEachReading();

        // Ten cycles take one reading each. The eleventh reading ends the claim.
        Instant endedAt = OPEN_UNTIL.plusMillis(10);
        Assertions.assertThat(this.claim(1)).contains(new DeferralTarget(endedAt, endedAt.plusSeconds(60)));

        this.verifyCalls(10, 10);
        this.verifyRecording(0, 1);
    }

    @Test
    void confirmsAClaimInTheTenthCycle() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(false, false, false, false, false, false, false, false, false, true);

        Assertions.assertThat(this.claim(1)).isEmpty();

        this.verifyCalls(10, 10);
        this.verifyRecording(1, 0);
    }

    // The claim expires at 12:02:00 and the response timeout is five seconds.
    @ParameterizedTest
    @CsvSource({"2026-01-01T12:01:54Z, true", "2026-01-01T12:01:54.001Z, false", "2026-01-01T12:02:00Z, false", "2026-01-01T12:02:30Z, false"})
    void sendsAConfirmedClaimOnlyWithEnoughRemainingHold(Instant checkedAt, boolean sendable) {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(OPEN_UNTIL, checkedAt);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(true);

        Assertions.assertThat(this.claim(1)).isEqualTo(sendable ? Optional.empty() : Optional.of(new DeferralTarget(checkedAt, EXPIRES_AT)));

        this.verifyCalls(1, 1);
        this.verifyRecording(1, 0);
    }

    @ParameterizedTest
    @EnumSource(InterruptedStep.class)
    void failsAnInterruptedClaimWithoutAnotherCycleOrAnUnconfirmedReport(InterruptedStep interruptedStep) {
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL).thenAnswer(_ -> {
            interruptAt(interruptedStep, InterruptedStep.SEND_CHECK);
            return OPEN_UNTIL;
        });
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
            interruptAt(interruptedStep, InterruptedStep.READ);
            if (interruptAt(interruptedStep, InterruptedStep.FAILED_READ)) {
                throw new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
            }
            return Optional.of(STORED_ENDPOINT_CIRCUIT_BREAKER);
        });
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenAnswer(_ -> {
            interruptAt(interruptedStep, InterruptedStep.APPLIED_WRITE);
            return !interruptAt(interruptedStep, InterruptedStep.LOST_WRITE);
        });
        interruptAt(interruptedStep, InterruptedStep.BEFORE_CLAIM);

        Throwable throwable = Assertions.catchThrowable(() -> this.claim(1));
        boolean interrupted = Thread.interrupted();

        Assertions.assertThat(throwable).isExactlyInstanceOf(ProbeClaimInterruptedException.class).hasMessage("Probe claim was interrupted").hasNoCause();
        Assertions.assertThat(interrupted).isTrue();
        this.verifyCalls(interruptedStep.reads, interruptedStep.writes);
        this.verifyRecording(interruptedStep.confirmedClaims, 0);
    }

    @Test
    void deliversAConfirmedClaimWhenTheMetricFails() {
        this.returnBreakers(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnTimes(OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenReturn(true);

        Assertions.assertThat(this.claim(CircuitBreakerPropertiesFixtures.create(), new EndpointProbeRecorder(MeterRegistryFixtures.failing()), WEBHOOK_EVENT)).isEmpty();

        this.verifyCalls(1, 1);
    }

    private Optional<DeferralTarget> claim(int maximumProbes) {
        return this.claim(CircuitBreakerPropertiesFixtures.withMaximumProbes(maximumProbes), this.endpointProbeRecorder, WEBHOOK_EVENT);
    }

    private Optional<DeferralTarget> claim(CircuitBreakerProperties circuitBreakerProperties, EndpointProbeRecorder endpointProbeRecorder, WebhookEvent webhookEvent) {
        return new EndpointProbeClaimService(this.endpointCircuitBreakerRepository, endpointProbeRecorder, circuitBreakerProperties, WebhookPropertiesFixtures.create(), this.clock).claim(ENDPOINT_HEALTH_KEY, webhookEvent);
    }

    private void returnBreakers(EndpointCircuitBreaker... endpointCircuitBreakers) {
        OngoingStubbing<Optional<EndpointCircuitBreaker>> ongoingStubbing = Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY));
        for (EndpointCircuitBreaker endpointCircuitBreaker : endpointCircuitBreakers) {
            ongoingStubbing = ongoingStubbing.thenReturn(Optional.of(endpointCircuitBreaker));
        }
    }

    private void returnTimes(Instant firstInstant, Instant... laterInstants) {
        Mockito.when(this.clock.instant()).thenReturn(firstInstant, laterInstants);
    }

    private void advanceTheClockOneMillisecondForEachReading() {
        AtomicReference<Instant> currentInstantReference = new AtomicReference<>(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenAnswer(_ -> currentInstantReference.getAndUpdate(instant -> instant.plusMillis(1)));
    }

    private AtomicReference<EndpointCircuitBreaker> loseTheResultOfAnAppliedWrite() {
        AtomicReference<EndpointCircuitBreaker> storedEndpointCircuitBreakerReference = new AtomicReference<>(STORED_ENDPOINT_CIRCUIT_BREAKER);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(Mockito.any(), Mockito.eq(7L))).thenAnswer(invocation -> {
            storedEndpointCircuitBreakerReference.set(invocation.getArgument(0));
            return false;
        });
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> Optional.of(storedEndpointCircuitBreakerReference.get()));
        return storedEndpointCircuitBreakerReference;
    }

    private EndpointCircuitBreaker captureReplacement(long expectedRevision) {
        ArgumentCaptor<EndpointCircuitBreaker> argumentCaptor = ArgumentCaptor.forClass(EndpointCircuitBreaker.class);
        Mockito.verify(this.endpointCircuitBreakerRepository).replace(argumentCaptor.capture(), Mockito.eq(expectedRevision));
        return argumentCaptor.getValue();
    }

    private void verifyCalls(int reads, int writes) {
        Mockito.verify(this.endpointCircuitBreakerRepository, Mockito.times(reads)).findByKey(ENDPOINT_HEALTH_KEY);
        Mockito.verify(this.endpointCircuitBreakerRepository, Mockito.times(writes)).replace(Mockito.any(), Mockito.anyLong());
        Mockito.verifyNoMoreInteractions(this.endpointCircuitBreakerRepository);
    }

    private void verifyRecording(int confirmedClaims, int unconfirmedClaims) {
        Mockito.verify(this.endpointProbeRecorder, Mockito.times(confirmedClaims)).recordConfirmedClaim(WEBHOOK_EVENT);
        Mockito.verify(this.endpointProbeRecorder, Mockito.times(unconfirmedClaims)).recordUnconfirmedClaim(WEBHOOK_EVENT);
        Mockito.verifyNoMoreInteractions(this.endpointProbeRecorder);
    }

    private static boolean interruptAt(InterruptedStep selectedInterruptedStep, InterruptedStep currentInterruptedStep) {
        if (!Objects.equals(selectedInterruptedStep, currentInterruptedStep)) {
            return false;
        }
        Thread.currentThread().interrupt();
        return true;
    }

    @RequiredArgsConstructor
    private enum InterruptedStep {
        BEFORE_CLAIM(0, 0, 0),
        READ(1, 0, 0),
        FAILED_READ(1, 0, 0),
        LOST_WRITE(1, 1, 0),
        APPLIED_WRITE(1, 1, 1),
        SEND_CHECK(1, 1, 1);

        private final int reads;
        private final int writes;
        private final int confirmedClaims;
    }
}
