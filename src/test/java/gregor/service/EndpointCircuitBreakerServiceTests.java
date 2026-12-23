package gregor.service;

import gregor.component.EndpointCircuitBreakerTransitionRecorder;
import gregor.config.CircuitBreakerPropertiesFixtures;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointHealthRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;

class EndpointCircuitBreakerServiceTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final Instant OPENED_AT = Instant.parse("2026-01-01T12:04:00Z");
    private static final Instant OPEN_UNTIL = Instant.parse("2026-01-01T12:05:00Z");
    private static final EndpointHealth FAILING_ENDPOINT_HEALTH = EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 5L, EndpointHealthState.UNHEALTHY, OPENED_AT, 5, 0, EndpointHealthFixtures.signals("FFFFF"));
    private static final EndpointHealth RECOVERING_ENDPOINT_HEALTH = EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 6L, EndpointHealthState.DEGRADED, OPEN_UNTIL, 0, 1, EndpointHealthFixtures.signals("FFFFFS"));
    private static final EndpointCircuitBreaker FIRST_ENDPOINT_CIRCUIT_BREAKER = EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, OPENED_AT, OPEN_UNTIL);
    private static final EndpointCircuitBreaker STORED_ENDPOINT_CIRCUIT_BREAKER = EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 7L, OPENED_AT, OPEN_UNTIL);
    private static final EndpointCircuitBreaker CLOSED_ENDPOINT_CIRCUIT_BREAKER = EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 8L, OPEN_UNTIL);

    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = Mockito.mock(EndpointCircuitBreakerRepository.class);
    private final EndpointHealthRepository endpointHealthRepository = Mockito.mock(EndpointHealthRepository.class);
    private final EndpointCircuitBreakerTransitionRecorder endpointCircuitBreakerTransitionRecorder = Mockito.mock(EndpointCircuitBreakerTransitionRecorder.class);
    private final Clock clock = Mockito.mock(Clock.class);
    private final EndpointCircuitBreakerService endpointCircuitBreakerService = this.service(this.endpointCircuitBreakerTransitionRecorder);

    @Test
    void insertsAndRecordsTheFirstOpening() {
        this.returnBreaker(null);
        this.returnHealth(FAILING_ENDPOINT_HEALTH);
        Mockito.when(this.endpointCircuitBreakerRepository.insertIfAbsent(FIRST_ENDPOINT_CIRCUIT_BREAKER)).thenReturn(true);

        this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY);

        this.verifyCalls(1, 1, 1, 0);
        Mockito.verify(this.endpointCircuitBreakerTransitionRecorder).recordTransition(null, FIRST_ENDPOINT_CIRCUIT_BREAKER);
        Mockito.verifyNoMoreInteractions(this.endpointCircuitBreakerTransitionRecorder);
        Mockito.verifyNoInteractions(this.clock);
    }

    @Test
    void replacesAndRecordsTheExactRevisionThatWasRead() {
        this.returnBreaker(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnHealth(RECOVERING_ENDPOINT_HEALTH);
        Mockito.when(this.endpointCircuitBreakerRepository.replace(CLOSED_ENDPOINT_CIRCUIT_BREAKER, 7L)).thenReturn(true);

        this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY);

        this.verifyCalls(1, 1, 0, 1);
        Mockito.verify(this.endpointCircuitBreakerTransitionRecorder).recordTransition(STORED_ENDPOINT_CIRCUIT_BREAKER, CLOSED_ENDPOINT_CIRCUIT_BREAKER);
        Mockito.verifyNoMoreInteractions(this.endpointCircuitBreakerTransitionRecorder);
        Mockito.verifyNoInteractions(this.clock);
    }

    @Test
    void writesAndRecordsNothingWithoutATransition() {
        this.returnBreaker(STORED_ENDPOINT_CIRCUIT_BREAKER);
        this.returnHealth(FAILING_ENDPOINT_HEALTH);

        this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY);

        this.verifyCalls(1, 1, 0, 0);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerTransitionRecorder);
    }

    // The second cycle must use the breaker and the health record of the writer that won the race.
    @Test
    void readsTheBreakerBeforeHealthAgainAfterALostWrite() {
        EndpointCircuitBreaker recoveredEndpointCircuitBreaker = EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 2L, OPEN_UNTIL);
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty()).thenReturn(Optional.of(FIRST_ENDPOINT_CIRCUIT_BREAKER));
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(FAILING_ENDPOINT_HEALTH)).thenReturn(Optional.of(RECOVERING_ENDPOINT_HEALTH));
        Mockito.when(this.endpointCircuitBreakerRepository.replace(recoveredEndpointCircuitBreaker, 1L)).thenReturn(true);

        this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY);

        InOrder inOrder = Mockito.inOrder(this.endpointCircuitBreakerRepository, this.endpointHealthRepository, this.endpointCircuitBreakerTransitionRecorder);
        inOrder.verify(this.endpointCircuitBreakerRepository).findByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointHealthRepository).findByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointCircuitBreakerRepository).insertIfAbsent(FIRST_ENDPOINT_CIRCUIT_BREAKER);
        inOrder.verify(this.endpointCircuitBreakerRepository).findByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointHealthRepository).findByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointCircuitBreakerRepository).replace(recoveredEndpointCircuitBreaker, 1L);
        inOrder.verify(this.endpointCircuitBreakerTransitionRecorder).recordTransition(FIRST_ENDPOINT_CIRCUIT_BREAKER, recoveredEndpointCircuitBreaker);
        inOrder.verifyNoMoreInteractions();
    }

    @Test
    void resolvesAnUnknownWriteResultByReadingTheStoredBreaker() {
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty()).thenReturn(Optional.of(FIRST_ENDPOINT_CIRCUIT_BREAKER));
        this.returnHealth(FAILING_ENDPOINT_HEALTH);

        this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY);

        this.verifyCalls(2, 2, 1, 0);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerTransitionRecorder);
    }

    @Test
    void failsAfterTenUnconfirmedWrites() {
        this.returnBreaker(null);
        this.returnHealth(FAILING_ENDPOINT_HEALTH);

        assertNotConfirmed(Assertions.catchThrowable(() -> this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY)));

        this.verifyCalls(10, 10, 10, 0);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerTransitionRecorder);
    }

    @Test
    void failsForAMissingHealthRecordWithoutWriting() {
        this.returnBreaker(null);
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty());

        assertNotConfirmed(Assertions.catchThrowable(() -> this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY)));

        this.verifyCalls(1, 1, 0, 0);
    }

    @Test
    void failsForAnInconsistentHealthRecordWithoutWriting() {
        this.returnBreaker(null);
        this.returnHealth(EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 5L, EndpointHealthState.HEALTHY, OPENED_AT, 5, 0, EndpointHealthFixtures.signals("FFFFF")));

        assertNotConfirmed(Assertions.catchThrowable(() -> this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY)));

        this.verifyCalls(1, 1, 0, 0);
    }

    @Test
    void propagatesABreakerReadFailureWithoutWriting() {
        IllegalStateException exception = new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenThrow(exception);

        Assertions.assertThatThrownBy(() -> this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY)).isSameAs(exception);

        this.verifyCalls(1, 0, 0, 0);
    }

    @Test
    void propagatesAHealthReadFailureWithoutWriting() {
        IllegalStateException exception = new IllegalStateException("Endpoint health persistence not confirmed");
        this.returnBreaker(null);
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenThrow(exception);

        Assertions.assertThatThrownBy(() -> this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY)).isSameAs(exception);

        this.verifyCalls(1, 1, 0, 0);
    }

    @Test
    void failsAnInterruptedThreadBeforeReading() {
        Thread.currentThread().interrupt();

        this.assertInterruptedFailure();

        Mockito.verifyNoInteractions(this.endpointCircuitBreakerRepository, this.endpointHealthRepository);
    }

    @Test
    void startsNoFurtherCycleAfterAnInterruptedWrite() {
        this.returnBreaker(null);
        this.returnHealth(FAILING_ENDPOINT_HEALTH);
        Mockito.when(this.endpointCircuitBreakerRepository.insertIfAbsent(FIRST_ENDPOINT_CIRCUIT_BREAKER)).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            return false;
        });

        this.assertInterruptedFailure();

        this.verifyCalls(1, 1, 1, 0);
    }

    @Test
    void completesTheUpdateOnceWhenTheMetricFails() {
        MeterRegistry failingMeterRegistry = Mockito.mock(
                MeterRegistry.class,
                _ -> {
                    throw new IllegalStateException("private metric detail");
                }
        );
        this.returnBreaker(null);
        this.returnHealth(FAILING_ENDPOINT_HEALTH);
        Mockito.when(this.endpointCircuitBreakerRepository.insertIfAbsent(FIRST_ENDPOINT_CIRCUIT_BREAKER)).thenReturn(true);

        this.service(new EndpointCircuitBreakerTransitionRecorder(failingMeterRegistry)).evaluate(ENDPOINT_HEALTH_KEY);

        this.verifyCalls(1, 1, 1, 0);
    }

    @Test
    void derivesTheEffectiveStateFromTheClockInBothDirectionsWithoutWriting() {
        this.returnBreaker(STORED_ENDPOINT_CIRCUIT_BREAKER);
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL.minusMillis(1), OPEN_UNTIL, OPEN_UNTIL.plusSeconds(3_600), OPENED_AT);

        Assertions.assertThat(this.endpointCircuitBreakerService.findEffectiveState(ENDPOINT_HEALTH_KEY)).isEqualTo(CircuitBreakerState.OPEN);
        Assertions.assertThat(this.endpointCircuitBreakerService.findEffectiveState(ENDPOINT_HEALTH_KEY)).isEqualTo(CircuitBreakerState.HALF_OPEN);
        Assertions.assertThat(this.endpointCircuitBreakerService.findEffectiveState(ENDPOINT_HEALTH_KEY)).isEqualTo(CircuitBreakerState.HALF_OPEN);
        Assertions.assertThat(this.endpointCircuitBreakerService.findEffectiveState(ENDPOINT_HEALTH_KEY)).isEqualTo(CircuitBreakerState.OPEN);

        this.verifyCalls(4, 0, 0, 0);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerTransitionRecorder);
    }

    @ParameterizedTest
    @CsvSource({"false, 2026-01-01T12:00:00Z", "false, 2027-01-01T12:00:00Z", "true, 2026-01-01T12:00:00Z", "true, 2027-01-01T12:00:00Z"})
    void aMissingOrClosedBreakerIsClosedAtAnyTime(boolean stored, Instant now) {
        this.returnBreaker(stored ? CLOSED_ENDPOINT_CIRCUIT_BREAKER : null);
        Mockito.when(this.clock.instant()).thenReturn(now);

        Assertions.assertThat(this.endpointCircuitBreakerService.findEffectiveState(ENDPOINT_HEALTH_KEY)).isEqualTo(CircuitBreakerState.CLOSED);

        this.verifyCalls(1, 0, 0, 0);
    }

    private EndpointCircuitBreakerService service(EndpointCircuitBreakerTransitionRecorder endpointCircuitBreakerTransitionRecorder) {
        return new EndpointCircuitBreakerService(this.endpointCircuitBreakerRepository, this.endpointHealthRepository, endpointCircuitBreakerTransitionRecorder, CircuitBreakerPropertiesFixtures.create(), this.clock);
    }

    private void returnBreaker(@Nullable EndpointCircuitBreaker endpointCircuitBreaker) {
        Mockito.when(this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.ofNullable(endpointCircuitBreaker));
    }

    private void returnHealth(EndpointHealth endpointHealth) {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(endpointHealth));
    }

    private void assertInterruptedFailure() {
        Throwable failure;
        boolean interrupted;
        try {
            failure = Assertions.catchThrowable(() -> this.endpointCircuitBreakerService.evaluate(ENDPOINT_HEALTH_KEY));
        } finally {
            interrupted = Thread.interrupted();
        }
        Assertions.assertThat(interrupted).isTrue();
        assertNotConfirmed(failure);
    }

    private void verifyCalls(int breakerReads, int healthReads, int inserts, int replacements) {
        Mockito.verify(this.endpointCircuitBreakerRepository, Mockito.times(breakerReads)).findByKey(ENDPOINT_HEALTH_KEY);
        Mockito.verify(this.endpointCircuitBreakerRepository, Mockito.times(inserts)).insertIfAbsent(Mockito.any());
        Mockito.verify(this.endpointCircuitBreakerRepository, Mockito.times(replacements)).replace(Mockito.any(), Mockito.anyLong());
        Mockito.verify(this.endpointHealthRepository, Mockito.times(healthReads)).findByKey(ENDPOINT_HEALTH_KEY);
        Mockito.verifyNoMoreInteractions(this.endpointCircuitBreakerRepository, this.endpointHealthRepository);
    }

    private static void assertNotConfirmed(Throwable failure) {
        Assertions.assertThat(failure).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Endpoint circuit breaker persistence not confirmed").hasNoCause();
        Assertions.assertThat(failure.getSuppressed()).isEmpty();
    }
}
