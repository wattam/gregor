package gregor.entity;

import org.springframework.data.cassandra.core.cql.Ordering;
import org.springframework.data.cassandra.core.cql.PrimaryKeyType;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyClass;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyColumn;

import java.util.UUID;

@PrimaryKeyClass
public record DeliveryAttemptKey(
        @PrimaryKeyColumn(name = "tenant_id", ordinal = 0, type = PrimaryKeyType.PARTITIONED) UUID tenantId,
        @PrimaryKeyColumn(name = "event_id", ordinal = 1, type = PrimaryKeyType.PARTITIONED) UUID eventId,
        @PrimaryKeyColumn(name = "endpoint_id", ordinal = 2, type = PrimaryKeyType.PARTITIONED) UUID endpointId,
        @PrimaryKeyColumn(name = "replay_count", ordinal = 3, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING) int replayCount,
        @PrimaryKeyColumn(name = "attempt_number", ordinal = 4, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING) int attemptNumber
) {}
