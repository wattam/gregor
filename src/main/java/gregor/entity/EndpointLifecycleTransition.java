package gregor.entity;

import java.time.Instant;
import java.util.UUID;

public record EndpointLifecycleTransition(EndpointHealthKey endpointHealthKey, long revision, UUID transitionId, EndpointLifecycleState fromState, EndpointLifecycleState toState, String actor, EndpointLifecycleActorType actorType, String reason, Instant transitionedAt) {}
