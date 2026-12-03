package gregor.entity;

import gregor.component.DeadLetterOccurrenceIds;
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
        @PrimaryKeyColumn(name = "replay_count", ordinal = 3, type = PrimaryKeyType.CLUSTERED, ordering = Ordering.DESCENDING) int replayCount
) {

    public static DeadLetterOccurrenceKey canonical(UUID eventId, int replayCount) {
        return new DeadLetterOccurrenceKey(DeadLetterOccurrenceIds.bucketForEvent(eventId), (byte) 0, eventId, replayCount);
    }

    public static DeadLetterOccurrenceKey locator(UUID occurrenceId) {
        return new DeadLetterOccurrenceKey(DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId), (byte) 1, occurrenceId, -1);
    }
}
