package gregor.entity;

import org.jspecify.annotations.Nullable;

// The token is the Cassandra partition token. The health is null when the row is unreadable.
public record StoredEndpointHealth(EndpointHealthKey endpointHealthKey, long token, @Nullable EndpointHealth endpointHealth) {}
