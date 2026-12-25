package gregor.entity;

import lombok.With;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

public record EndpointCircuitBreaker(
        EndpointHealthKey endpointHealthKey,
        @With long revision,
        CircuitBreakerState state,
        @Nullable Instant openedAt,
        @Nullable Instant openUntil,
        @Nullable Instant closedAt,
        @With List<EndpointProbeClaim> probeClaims
) {

    public EndpointCircuitBreaker {
        probeClaims = List.copyOf(probeClaims);
    }

    public static EndpointCircuitBreaker open(EndpointHealthKey endpointHealthKey, long revision, Instant openedAt, Duration cooldown) {
        return new EndpointCircuitBreaker(endpointHealthKey, revision, CircuitBreakerState.OPEN, openedAt, openedAt.plus(cooldown), null, List.of());
    }

    public static EndpointCircuitBreaker closed(EndpointHealthKey endpointHealthKey, long revision, Instant closedAt) {
        return new EndpointCircuitBreaker(endpointHealthKey, revision, CircuitBreakerState.CLOSED, null, null, closedAt, List.of());
    }
}
