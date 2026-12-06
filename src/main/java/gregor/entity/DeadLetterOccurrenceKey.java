package gregor.entity;

import gregor.component.DeadLetterOccurrenceIds;
import gregor.dto.DeliveryKey;
import org.springframework.data.cassandra.core.cql.Ordering;
import org.springframework.data.cassandra.core.cql.PrimaryKeyType;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyClass;
import org.springframework.data.cassandra.core.mapping.PrimaryKeyColumn;

import java.util.UUID;

@PrimaryKeyClass
public record DeadLetterOccurrenceKey(
        @PrimaryKeyColumn(name = "bucket", ordinal = 0, type = PrimaryKeyType.PARTITIONED) int bucket,
        @PrimaryKeyColumn(name = "row_kind", ordinal = 1, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING) byte rowKind,
        @PrimaryKeyColumn(name = "row_id", ordinal = 2, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING) UUID rowId,
        @PrimaryKeyColumn(name = "key_tenant_id", ordinal = 3, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING) UUID keyTenantId,
        @PrimaryKeyColumn(name = "key_endpoint_id", ordinal = 4, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.ASCENDING) UUID keyEndpointId,
        @PrimaryKeyColumn(name = "replay_count", ordinal = 5, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.DESCENDING) int replayCount
) {

    private static final UUID ZERO_UUID = new UUID(0L, 0L);

    public static DeadLetterOccurrenceKey canonical(DeliveryKey deliveryKey, int replayCount) {
        return new DeadLetterOccurrenceKey(DeadLetterOccurrenceIds.bucketForEvent(deliveryKey.eventId()), (byte) 0, deliveryKey.eventId(), deliveryKey.tenantId(), deliveryKey.endpointId(), replayCount);
    }

    public static DeadLetterOccurrenceKey locator(UUID occurrenceId) {
        return occurrenceAddress(occurrenceId, (byte) 1);
    }

    public static DeadLetterOccurrenceKey command(UUID occurrenceId) {
        return occurrenceAddress(occurrenceId, (byte) 2);
    }

    private static DeadLetterOccurrenceKey occurrenceAddress(UUID occurrenceId, byte rowKind) {
        return new DeadLetterOccurrenceKey(DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId), rowKind, occurrenceId, ZERO_UUID, ZERO_UUID, -1);
    }
}
