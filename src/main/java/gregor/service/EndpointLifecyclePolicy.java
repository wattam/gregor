package gregor.service;

import gregor.dto.EndpointLifecycleAction;
import gregor.entity.EndpointLifecycleState;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.util.Objects;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointLifecyclePolicy {

    public static EndpointLifecycleState apply(EndpointLifecycleAction endpointLifecycleAction, EndpointLifecycleState endpointLifecycleState) {
        return switch (endpointLifecycleAction) {
            case DISABLE -> EndpointLifecycleState.MANUALLY_DISABLED;
            case RE_ENABLE -> Objects.equals(endpointLifecycleState, EndpointLifecycleState.AUTOMATICALLY_DISABLED) ? EndpointLifecycleState.RECOVERING : EndpointLifecycleState.ENABLED;
        };
    }

    public static boolean permitsDelivery(EndpointLifecycleState endpointLifecycleState) {
        return switch (endpointLifecycleState) {
            case ENABLED, RECOVERING -> true;
            case MANUALLY_DISABLED, AUTOMATICALLY_DISABLED -> false;
        };
    }
}
