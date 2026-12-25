package gregor.service;

import gregor.config.CircuitBreakerPropertiesFixtures;
import gregor.config.properties.CircuitBreakerProperties;
import gregor.dto.DeliveryOutcome;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import gregor.entity.EndpointProbeClaim;
import gregor.entity.EndpointProbeClaimFixtures;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

class EndpointCircuitBreakerPolicyTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final CircuitBreakerProperties DEFAULT_CIRCUIT_BREAKER_PROPERTIES = CircuitBreakerPropertiesFixtures.create();
    private static final EndpointCircuitBreaker OPEN_ENDPOINT_CIRCUIT_BREAKER = open(3L, "12:04:00", "12:05:00");
    private static final EndpointCircuitBreaker CLOSED_ENDPOINT_CIRCUIT_BREAKER = closed(3L, "12:05:00");

    // Fixture signals are one minute apart and start at 12:00.
    @ParameterizedTest
    @CsvSource({"FFFFF, 12:04:00, 12:05:00", "FFFFFF, 12:05:00, 12:06:00", "FSFFFFF, 12:06:00, 12:07:00"})
    void opensAtTheNewestFailureWhenTheNewestRunReachesTheThreshold(String outcomes, String openedAt, String openUntil) {
        assertChange(null, EndpointHealthFixtures.signals(outcomes), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(1L, openedAt, openUntil));
    }

    @ParameterizedTest
    @ValueSource(strings = {"FFFF", "SFFFF", "FFFSFF", "FFFFFS", "S"})
    void staysClosedWhenTheNewestRunIsBelowTheThreshold(String outcomes) {
        assertNoChange(null, EndpointHealthFixtures.signals(outcomes), DEFAULT_CIRCUIT_BREAKER_PROPERTIES);
    }

    @Test
    void countsPermanentAndRetryableFailures() {
        List<EndpointHealthSignal> endpointHealthSignals = List.of(
                signal(1, "12:00:00", DeliveryOutcome.PERMANENT_FAILURE),
                signal(2, "12:01:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(3, "12:02:00", DeliveryOutcome.PERMANENT_FAILURE),
                signal(4, "12:03:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(5, "12:04:00", DeliveryOutcome.PERMANENT_FAILURE)
        );

        assertChange(null, endpointHealthSignals, DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(1L, "12:04:00", "12:05:00"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"PT0.001S", "PT1H", "PT24H"})
    void countsAFailureExactlyAtTheWindowLimitButNotOneMillisecondOlder(Duration failureWindow) {
        CircuitBreakerProperties circuitBreakerProperties = CircuitBreakerPropertiesFixtures.withFailureRule(2, failureWindow);
        Instant newestAttemptedAt = time("12:04:00");
        EndpointHealthSignal newestEndpointHealthSignal = signal(2, "12:04:00", DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal limitEndpointHealthSignal = EndpointHealthFixtures.signal(1, newestAttemptedAt.minus(failureWindow), DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal expiredEndpointHealthSignal = EndpointHealthFixtures.signal(1, newestAttemptedAt.minus(failureWindow).minusMillis(1), DeliveryOutcome.RETRYABLE_FAILURE);

        assertChange(null, List.of(limitEndpointHealthSignal, newestEndpointHealthSignal), circuitBreakerProperties, open(1L, "12:04:00", "12:05:00"));
        assertNoChange(null, List.of(expiredEndpointHealthSignal, newestEndpointHealthSignal), circuitBreakerProperties);
    }

    @ParameterizedTest
    @EnumSource(EndpointHealthState.class)
    void ignoresTheHealthState(EndpointHealthState endpointHealthState) {
        EndpointHealth endpointHealth = health(endpointHealthState, EndpointHealthFixtures.signals("FFFFF"));

        Assertions.assertThat(EndpointCircuitBreakerPolicy.evaluate(null, endpointHealth, DEFAULT_CIRCUIT_BREAKER_PROPERTIES)).contains(open(1L, "12:04:00", "12:05:00"));
    }

    @Test
    void countsOnlySignalsStrictlyAfterTheClosingTime() {
        EndpointCircuitBreaker closedEndpointCircuitBreaker = closed(3L, "12:00:00");

        assertNoChange(closedEndpointCircuitBreaker, EndpointHealthFixtures.signals("FFFFF"), DEFAULT_CIRCUIT_BREAKER_PROPERTIES);
        assertChange(closedEndpointCircuitBreaker, EndpointHealthFixtures.signals("FFFFFF"), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(4L, "12:05:00", "12:06:00"));
    }

    @Test
    void ignoresALateFailureAfterClosing() {
        List<EndpointHealthSignal> endpointHealthSignals = List.of(
                signal(1, "12:01:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(2, "12:02:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(3, "12:03:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(4, "12:04:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(5, "12:04:50", DeliveryOutcome.RETRYABLE_FAILURE)
        );

        assertNoChange(CLOSED_ENDPOINT_CIRCUIT_BREAKER, endpointHealthSignals, DEFAULT_CIRCUIT_BREAKER_PROPERTIES);
    }

    @ParameterizedTest
    @CsvSource({"12:04:30, SUCCEEDED", "12:04:59.999, SUCCEEDED", "12:04:59.999, RETRYABLE_FAILURE"})
    void ignoresSignalsBeforeOpenUntil(String attemptedAt, DeliveryOutcome deliveryOutcome) {
        assertNoChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(signal(1, attemptedAt, deliveryOutcome)), DEFAULT_CIRCUIT_BREAKER_PROPERTIES);
    }

    @ParameterizedTest
    @ValueSource(strings = {"12:05:00", "12:05:10"})
    void closesOnASuccessAtOrAfterOpenUntil(String attemptedAt) {
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(signal(1, attemptedAt, DeliveryOutcome.SUCCEEDED)), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, closed(4L, attemptedAt));
    }

    @ParameterizedTest
    @CsvSource({"12:05:00, 12:06:00, RETRYABLE_FAILURE", "12:05:10, 12:06:10, RETRYABLE_FAILURE", "12:05:10, 12:06:10, PERMANENT_FAILURE"})
    void reopensOnAFailureAtOrAfterOpenUntil(String attemptedAt, String openUntil, DeliveryOutcome deliveryOutcome) {
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(signal(1, attemptedAt, deliveryOutcome)), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(4L, attemptedAt, openUntil));
    }

    @Test
    void ignoresASuccessDuringTheCooldownOfAFailedRecovery() {
        List<EndpointHealthSignal> endpointHealthSignals = List.of(signal(1, "12:05:10", DeliveryOutcome.RETRYABLE_FAILURE), signal(2, "12:06:09.999", DeliveryOutcome.SUCCEEDED));

        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, endpointHealthSignals, DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(4L, "12:05:10", "12:06:10"));
    }

    @Test
    void closesOnlyAfterTheRequiredConsecutiveSuccesses() {
        CircuitBreakerProperties circuitBreakerProperties = CircuitBreakerPropertiesFixtures.withSuccessThreshold(2);
        EndpointHealthSignal firstEndpointHealthSignal = signal(1, "12:05:10", DeliveryOutcome.SUCCEEDED);

        assertNoChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(firstEndpointHealthSignal), circuitBreakerProperties);
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(firstEndpointHealthSignal, signal(2, "12:05:20", DeliveryOutcome.SUCCEEDED)), circuitBreakerProperties, closed(4L, "12:05:20"));
    }

    @Test
    void aFailureBeforeTheSuccessThresholdReopensAndRestartsTheSuccessCount() {
        CircuitBreakerProperties circuitBreakerProperties = CircuitBreakerPropertiesFixtures.withSuccessThreshold(2);
        List<EndpointHealthSignal> endpointHealthSignals = List.of(
                signal(1, "12:05:10", DeliveryOutcome.SUCCEEDED),
                signal(2, "12:05:20", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(3, "12:06:20", DeliveryOutcome.SUCCEEDED),
                signal(4, "12:06:30", DeliveryOutcome.SUCCEEDED)
        );

        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, endpointHealthSignals.subList(0, 2), circuitBreakerProperties, open(4L, "12:05:20", "12:06:20"));
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, endpointHealthSignals.subList(0, 3), circuitBreakerProperties, open(4L, "12:05:20", "12:06:20"));
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, endpointHealthSignals, circuitBreakerProperties, closed(4L, "12:06:30"));
    }

    @Test
    void processesSignalsWithEqualTimesInHealthOrder() {
        EndpointHealthSignal firstSuccess = signal(1, "12:05:00", DeliveryOutcome.SUCCEEDED);
        EndpointHealthSignal secondFailure = signal(2, "12:05:00", DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal firstFailure = signal(1, "12:05:00", DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal secondSuccess = signal(2, "12:05:00", DeliveryOutcome.SUCCEEDED);

        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(firstSuccess, secondFailure), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, closed(4L, "12:05:00"));
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(firstFailure, secondSuccess), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(4L, "12:05:00", "12:06:00"));
    }

    @Test
    void continuesThroughSeveralTransitionsInOneEvaluation() {
        List<EndpointHealthSignal> endpointHealthSignals = List.of(
                signal(1, "12:05:10", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(2, "12:06:10", DeliveryOutcome.SUCCEEDED),
                signal(3, "12:07:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(4, "12:08:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(5, "12:09:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(6, "12:10:00", DeliveryOutcome.RETRYABLE_FAILURE),
                signal(7, "12:11:00", DeliveryOutcome.RETRYABLE_FAILURE)
        );

        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, endpointHealthSignals, DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(4L, "12:11:00", "12:12:00"));
    }

    @Test
    void aChangedCooldownAppliesOnlyToLaterOpenings() {
        CircuitBreakerProperties circuitBreakerProperties = CircuitBreakerPropertiesFixtures.withCooldown(Duration.ofMinutes(10));

        assertNoChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, EndpointHealthFixtures.signals("FFFFF"), circuitBreakerProperties);
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(signal(1, "12:05:00", DeliveryOutcome.SUCCEEDED)), circuitBreakerProperties, closed(4L, "12:05:00"));
        assertChange(OPEN_ENDPOINT_CIRCUIT_BREAKER, List.of(signal(1, "12:05:00", DeliveryOutcome.RETRYABLE_FAILURE)), circuitBreakerProperties, open(4L, "12:05:00", "12:15:00"));
    }

    @Test
    void everyTransitionKeepsAllStoredClaimsIncludingExpiredClaims() {
        List<EndpointProbeClaim> endpointProbeClaims = List.of(EndpointProbeClaimFixtures.claim(1, time("12:06:10")), EndpointProbeClaimFixtures.claim(2, time("12:00:00")));
        EndpointCircuitBreaker openEndpointCircuitBreaker = OPEN_ENDPOINT_CIRCUIT_BREAKER.withProbeClaims(endpointProbeClaims);
        EndpointCircuitBreaker closedEndpointCircuitBreaker = closed(3L, "11:59:00").withProbeClaims(endpointProbeClaims);

        assertChange(openEndpointCircuitBreaker, List.of(signal(1, "12:05:10", DeliveryOutcome.SUCCEEDED)), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, closed(4L, "12:05:10").withProbeClaims(endpointProbeClaims));
        assertChange(openEndpointCircuitBreaker, List.of(signal(1, "12:05:10", DeliveryOutcome.RETRYABLE_FAILURE)), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(4L, "12:05:10", "12:06:10").withProbeClaims(endpointProbeClaims));
        assertChange(closedEndpointCircuitBreaker, EndpointHealthFixtures.signals("FFFFF"), DEFAULT_CIRCUIT_BREAKER_PROPERTIES, open(4L, "12:04:00", "12:05:00").withProbeClaims(endpointProbeClaims));
    }

    @Test
    void claimsAloneCauseNoTransition() {
        EndpointCircuitBreaker endpointCircuitBreaker = OPEN_ENDPOINT_CIRCUIT_BREAKER.withProbeClaims(List.of(EndpointProbeClaimFixtures.claim(1, time("12:06:00"))));

        assertNoChange(endpointCircuitBreaker, EndpointHealthFixtures.signals("FFFFF"), DEFAULT_CIRCUIT_BREAKER_PROPERTIES);
    }

    private static void assertChange(
            @Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker,
            List<EndpointHealthSignal> endpointHealthSignals,
            CircuitBreakerProperties circuitBreakerProperties,
            EndpointCircuitBreaker expectedEndpointCircuitBreaker
    ) {
        EndpointHealth endpointHealth = health(EndpointHealthState.DEGRADED, endpointHealthSignals);

        Assertions.assertThat(EndpointCircuitBreakerPolicy.evaluate(storedEndpointCircuitBreaker, endpointHealth, circuitBreakerProperties)).contains(expectedEndpointCircuitBreaker);
        Assertions.assertThat(EndpointCircuitBreakerPolicy.evaluate(expectedEndpointCircuitBreaker, endpointHealth, circuitBreakerProperties)).as("repeated evaluation of the same signals").isEmpty();
    }

    private static void assertNoChange(@Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker, List<EndpointHealthSignal> endpointHealthSignals, CircuitBreakerProperties circuitBreakerProperties) {
        Assertions.assertThat(EndpointCircuitBreakerPolicy.evaluate(storedEndpointCircuitBreaker, health(EndpointHealthState.DEGRADED, endpointHealthSignals), circuitBreakerProperties)).isEmpty();
    }

    // The policy reads only the key and the signals.
    private static EndpointHealth health(EndpointHealthState endpointHealthState, List<EndpointHealthSignal> endpointHealthSignals) {
        return EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 9L, endpointHealthState, endpointHealthSignals.getFirst().attemptedAt(), 0, 0, endpointHealthSignals);
    }

    private static EndpointHealthSignal signal(int eventNumber, String attemptedAt, DeliveryOutcome deliveryOutcome) {
        return EndpointHealthFixtures.signal(eventNumber, time(attemptedAt), deliveryOutcome);
    }

    private static EndpointCircuitBreaker open(long revision, String openedAt, String openUntil) {
        return EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, revision, time(openedAt), time(openUntil));
    }

    private static EndpointCircuitBreaker closed(long revision, String closedAt) {
        return EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, revision, time(closedAt));
    }

    private static Instant time(String timeOfDay) {
        return Instant.parse("2026-01-01T" + timeOfDay + "Z");
    }
}
