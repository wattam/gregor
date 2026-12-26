package gregor.dto;

import gregor.entity.EndpointLifecycleState;

public record AutomaticLifecycleDecision(EndpointLifecycleState targetEndpointLifecycleState, String reason) {}
