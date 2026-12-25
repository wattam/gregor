package gregor.dto;

public record EndpointLifecycleCommandRequest(long expectedRevision, String actor, String reason) {}
