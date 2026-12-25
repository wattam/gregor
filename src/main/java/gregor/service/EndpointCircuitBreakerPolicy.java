package gregor.service;

import gregor.config.properties.CircuitBreakerProperties;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointProbeClaim;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointCircuitBreakerPolicy {

    // Transitions use signal times and stored times, never the wall clock.
    public static Optional<EndpointCircuitBreaker> evaluate(@Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker, EndpointHealth endpointHealth, CircuitBreakerProperties circuitBreakerProperties) {
        long storedRevision = Objects.isNull(storedEndpointCircuitBreaker) ? 0L : storedEndpointCircuitBreaker.revision();
        EndpointCircuitBreaker evaluatedEndpointCircuitBreaker = storedEndpointCircuitBreaker;
        if (isOpen(evaluatedEndpointCircuitBreaker)) {
            evaluatedEndpointCircuitBreaker = recover(evaluatedEndpointCircuitBreaker, endpointHealth.signals(), circuitBreakerProperties);
        }
        if (!isOpen(evaluatedEndpointCircuitBreaker)) {
            evaluatedEndpointCircuitBreaker = openIfFailing(evaluatedEndpointCircuitBreaker, storedRevision, endpointHealth, circuitBreakerProperties);
        }
        if (Objects.isNull(evaluatedEndpointCircuitBreaker) || Objects.equals(evaluatedEndpointCircuitBreaker, storedEndpointCircuitBreaker)) {
            return Optional.empty();
        }
        List<EndpointProbeClaim> storedEndpointProbeClaims = Objects.isNull(storedEndpointCircuitBreaker) ? List.of() : storedEndpointCircuitBreaker.probeClaims();
        return Optional.of(evaluatedEndpointCircuitBreaker.withRevision(storedRevision + 1L).withProbeClaims(storedEndpointProbeClaims));
    }

    public static CircuitBreakerState effectiveState(@Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker, Instant readAt) {
        if (Objects.isNull(storedEndpointCircuitBreaker) || !isOpen(storedEndpointCircuitBreaker)) {
            return CircuitBreakerState.CLOSED;
        }
        return readAt.isBefore(Objects.requireNonNull(storedEndpointCircuitBreaker.openUntil())) ? CircuitBreakerState.OPEN : CircuitBreakerState.HALF_OPEN;
    }

    private static EndpointCircuitBreaker recover(EndpointCircuitBreaker openEndpointCircuitBreaker, List<EndpointHealthSignal> endpointHealthSignals, CircuitBreakerProperties circuitBreakerProperties) {
        EndpointCircuitBreaker currentEndpointCircuitBreaker = openEndpointCircuitBreaker;
        int consecutiveSuccesses = 0;
        for (EndpointHealthSignal endpointHealthSignal : endpointHealthSignals) {
            Instant attemptedAt = endpointHealthSignal.attemptedAt();
            if (attemptedAt.isBefore(Objects.requireNonNull(currentEndpointCircuitBreaker.openUntil()))) {
                continue;
            }
            if (endpointHealthSignal.isFailure()) {
                currentEndpointCircuitBreaker = EndpointCircuitBreaker.open(openEndpointCircuitBreaker.endpointHealthKey(), openEndpointCircuitBreaker.revision(), attemptedAt, circuitBreakerProperties.cooldown());
                consecutiveSuccesses = 0;
            } else {
                consecutiveSuccesses++;
                if (consecutiveSuccesses == circuitBreakerProperties.halfOpenSuccessThreshold()) {
                    return EndpointCircuitBreaker.closed(openEndpointCircuitBreaker.endpointHealthKey(), openEndpointCircuitBreaker.revision(), attemptedAt);
                }
            }
        }
        return currentEndpointCircuitBreaker;
    }

    private static @Nullable EndpointCircuitBreaker openIfFailing(@Nullable EndpointCircuitBreaker closedEndpointCircuitBreaker, long revision, EndpointHealth endpointHealth, CircuitBreakerProperties circuitBreakerProperties) {
        List<EndpointHealthSignal> eligibleSignals = Objects.isNull(closedEndpointCircuitBreaker)
                ? endpointHealth.signals()
                : endpointHealth.signals().stream().filter(endpointHealthSignal -> endpointHealthSignal.attemptedAt().isAfter(Objects.requireNonNull(closedEndpointCircuitBreaker.closedAt()))).toList();
        if (eligibleSignals.isEmpty()) {
            return closedEndpointCircuitBreaker;
        }
        Instant newestAttemptedAt = eligibleSignals.getLast().attemptedAt();
        Instant windowStart = newestAttemptedAt.minus(circuitBreakerProperties.failureWindow());
        long consecutiveFailures = eligibleSignals.reversed().stream().takeWhile(EndpointHealthSignal::isFailure).filter(endpointHealthSignal -> !endpointHealthSignal.attemptedAt().isBefore(windowStart)).count();
        return consecutiveFailures >= circuitBreakerProperties.failureThreshold()
                ? EndpointCircuitBreaker.open(endpointHealth.endpointHealthKey(), revision, newestAttemptedAt, circuitBreakerProperties.cooldown())
                : closedEndpointCircuitBreaker;
    }

    private static boolean isOpen(@Nullable EndpointCircuitBreaker endpointCircuitBreaker) {
        return Objects.nonNull(endpointCircuitBreaker) && Objects.equals(endpointCircuitBreaker.state(), CircuitBreakerState.OPEN);
    }
}
