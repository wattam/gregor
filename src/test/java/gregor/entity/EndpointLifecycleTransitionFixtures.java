package gregor.entity;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointLifecycleTransitionFixtures {

    public static final UUID TRANSITION_ID = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
    public static final Instant TRANSITIONED_AT = Instant.parse("2026-01-01T12:00:00Z");

    public static EndpointLifecycleTransition transition(long revision, EndpointLifecycleState fromEndpointLifecycleState, EndpointLifecycleState toEndpointLifecycleState) {
        return transition(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, revision, TRANSITION_ID, fromEndpointLifecycleState, toEndpointLifecycleState);
    }

    public static EndpointLifecycleTransition transition(EndpointHealthKey endpointHealthKey, long revision, UUID transitionId, EndpointLifecycleState fromEndpointLifecycleState, EndpointLifecycleState toEndpointLifecycleState) {
        return new EndpointLifecycleTransition(endpointHealthKey, revision, transitionId, fromEndpointLifecycleState, toEndpointLifecycleState, "alice", EndpointLifecycleActorType.OPERATOR, "Receiver maintenance", TRANSITIONED_AT);
    }
}
