package gregor.entity;

import java.util.UUID;

public record EndpointHealthKey(UUID tenantId, UUID endpointId) {}
