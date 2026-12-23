package gregor.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthState;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record EndpointHealthResponse(
        UUID tenantId,
        UUID endpointId,
        EndpointHealthState state,
        Instant transitionedAt,
        Instant newestAttemptedAt,
        int consecutiveFailures,
        int consecutiveSuccesses,
        @JsonInclude(JsonInclude.Include.ALWAYS) List<EndpointHealthFailureResponse> recentFailures
) {

    public static EndpointHealthResponse from(EndpointHealth endpointHealth) {
        return new EndpointHealthResponse(
                endpointHealth.endpointHealthKey().tenantId(),
                endpointHealth.endpointHealthKey().endpointId(),
                endpointHealth.state(),
                endpointHealth.transitionedAt(),
                endpointHealth.newestAttemptedAt(),
                endpointHealth.consecutiveFailures(),
                endpointHealth.consecutiveSuccesses(),
                endpointHealth.recentFailures().stream().map(EndpointHealthFailureResponse::from).toList()
        );
    }
}
