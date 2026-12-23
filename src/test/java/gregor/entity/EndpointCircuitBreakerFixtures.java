package gregor.entity;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Instant;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointCircuitBreakerFixtures {

    public static EndpointCircuitBreaker open(EndpointHealthKey endpointHealthKey, long revision, Instant openedAt, Instant openUntil) {
        return new EndpointCircuitBreaker(endpointHealthKey, revision, CircuitBreakerState.OPEN, openedAt, openUntil, null);
    }

    public static EndpointCircuitBreaker closed(EndpointHealthKey endpointHealthKey, long revision, Instant closedAt) {
        return new EndpointCircuitBreaker(endpointHealthKey, revision, CircuitBreakerState.CLOSED, null, null, closedAt);
    }
}
