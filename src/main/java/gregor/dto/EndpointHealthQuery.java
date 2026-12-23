package gregor.dto;

import gregor.entity.EndpointHealthState;
import org.jspecify.annotations.Nullable;

import java.util.UUID;

public record EndpointHealthQuery(@Nullable UUID tenantId, @Nullable EndpointHealthState state, int limit, @Nullable EndpointHealthCursor endpointHealthCursor) {}
