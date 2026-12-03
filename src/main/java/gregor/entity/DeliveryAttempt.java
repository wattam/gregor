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
        @Column("tenant_id") UUID tenantId,
        @Column("endpoint_id") UUID endpointId,
        @Column("event_type") String eventType,
        @Column("outcome") DeliveryOutcome outcome,
        @Column("http_status") @Nullable Integer httpStatus,
        @Column("latency_ms") long latencyMs,
        @Column("attempted_at") Instant attemptedAt,
        @Column("details") @Frozen @Nullable Map<String, String> details,
        @Column("retry_count") int retryCount,
        @Column("replay_count") int replayCount,
        @Column("dead_lettered") boolean deadLettered
) {

    @PersistenceCreator
    public DeliveryAttempt {
        if (Objects.nonNull(details)) {
            details = Map.copyOf(details);
        }
    }

    public DeliveryAttempt(
            UUID attemptId,
            UUID eventId,
            UUID tenantId,
            UUID endpointId,
            String eventType,
            int attemptNumber,
            DeliveryOutcome outcome,
            @Nullable Integer httpStatus,
            long latencyMs,
            Instant attemptedAt,
            @Nullable Map<String, String> details,
            int retryCount,
            int replayCount,
            boolean deadLettered
    ) {
        this(new DeliveryAttemptKey(eventId, attemptNumber), attemptId, tenantId, endpointId, eventType, outcome, httpStatus, latencyMs, attemptedAt, details, retryCount, replayCount, deadLettered);
    }

    public UUID eventId() {
        return this.deliveryAttemptKey.eventId();
    }

    public int attemptNumber() {
        return this.deliveryAttemptKey.attemptNumber();
    }
}
