package gregor.entity;

import gregor.dto.DeliveryOutcome;
import org.jspecify.annotations.Nullable;
import org.springframework.data.annotation.PersistenceCreator;
import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.Frozen;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Table("delivery_attempt")
public record DeliveryAttempt(
        @PrimaryKey DeliveryAttemptKey deliveryAttemptKey,
        @Column("attempt_id") UUID attemptId,
        @Column("event_type") String eventType,
        @Column("outcome") DeliveryOutcome outcome,
        @Column("http_status") @Nullable Integer httpStatus,
        @Column("latency_ms") long latencyMs,
        @Column("attempted_at") Instant attemptedAt,
        @Column("details") @Frozen @Nullable Map<String, String> details,
        @Column("retry_count") int retryCount,
        @Column("generation_start_attempt_count") int generationStartAttemptCount,
        @Column("dead_lettered") boolean deadLettered
) {

    @PersistenceCreator
    public DeliveryAttempt {
        if (Objects.nonNull(details)) {
            details = Map.copyOf(details);
        }
    }

    public UUID tenantId() {
        return this.deliveryAttemptKey.tenantId();
    }

    public UUID eventId() {
        return this.deliveryAttemptKey.eventId();
    }

    public UUID endpointId() {
        return this.deliveryAttemptKey.endpointId();
    }

    public int replayCount() {
        return this.deliveryAttemptKey.replayCount();
    }

    public int attemptNumber() {
        return this.deliveryAttemptKey.attemptNumber();
    }
}
