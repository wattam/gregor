package gregor.dto;

import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.UUID;

public record EndpointLifecycleResponse(UUID tenantId, UUID endpointId, EndpointLifecycleState state, long revision, @Nullable EndpointLifecycleTransitionResponse latestTransition) {

    // An endpoint without a transition is enabled at revision 0.
    public static EndpointLifecycleResponse from(EndpointHealthKey endpointHealthKey, @Nullable EndpointLifecycleTransition endpointLifecycleTransition) {
        if (Objects.isNull(endpointLifecycleTransition)) {
            return new EndpointLifecycleResponse(endpointHealthKey.tenantId(), endpointHealthKey.endpointId(), EndpointLifecycleState.ENABLED, 0L, null);
        }
        return new EndpointLifecycleResponse(endpointHealthKey.tenantId(), endpointHealthKey.endpointId(), endpointLifecycleTransition.toState(), endpointLifecycleTransition.revision(), EndpointLifecycleTransitionResponse.from(endpointLifecycleTransition));
    }
}
