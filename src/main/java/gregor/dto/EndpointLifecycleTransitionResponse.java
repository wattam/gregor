package gregor.dto;

import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;

import java.time.Instant;
import java.util.UUID;

public record EndpointLifecycleTransitionResponse(UUID transitionId, EndpointLifecycleState fromState, String actor, EndpointLifecycleActorType actorType, String reason, Instant transitionedAt) {

    public static EndpointLifecycleTransitionResponse from(EndpointLifecycleTransition endpointLifecycleTransition) {
        return new EndpointLifecycleTransitionResponse(endpointLifecycleTransition.transitionId(), endpointLifecycleTransition.fromState(), endpointLifecycleTransition.actor(), endpointLifecycleTransition.actorType(), endpointLifecycleTransition.reason(), endpointLifecycleTransition.transitionedAt());
    }
}
