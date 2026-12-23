package gregor.dto;

import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.UUID;

public record EndpointHealthItemResponse(
        UUID tenantId,
        UUID endpointId,
        @Nullable EndpointHealthState state,
        @Nullable Instant transitionedAt,
        @Nullable Instant newestAttemptedAt,
        @Nullable Integer consecutiveFailures,
        @Nullable Integer consecutiveSuccesses,
        @Nullable Boolean invalid
) {

    public static EndpointHealthItemResponse fromValid(EndpointHealth endpointHealth) {
        return new EndpointHealthItemResponse(
                endpointHealth.endpointHealthKey().tenantId(),
                endpointHealth.endpointHealthKey().endpointId(),
                endpointHealth.state(),
                endpointHealth.transitionedAt(),
                endpointHealth.newestAttemptedAt(),
                endpointHealth.consecutiveFailures(),
                endpointHealth.consecutiveSuccesses(),
                null
        );
    }

    public static EndpointHealthItemResponse fromInvalid(EndpointHealthKey endpointHealthKey) {
        return new EndpointHealthItemResponse(endpointHealthKey.tenantId(), endpointHealthKey.endpointId(), null, null, null, null, null, true);
    }
}
