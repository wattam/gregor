package gregor.entity;

import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import org.jspecify.annotations.Nullable;
import org.springframework.data.annotation.PersistenceCreator;
import org.springframework.data.cassandra.core.mapping.Column;
import org.springframework.data.cassandra.core.mapping.PrimaryKey;
import org.springframework.data.cassandra.core.mapping.Table;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Table("dead_letter_occurrence")
public record DeadLetterOccurrence(
        @PrimaryKey DeadLetterOccurrenceKey deadLetterOccurrenceKey,
        @Column("occurrence_id") @Nullable UUID occurrenceId,
        @Column("target_tenant_id") @Nullable UUID targetTenantId,
        @Column("target_event_id") @Nullable UUID targetEventId,
        @Column("target_endpoint_id") @Nullable UUID targetEndpointId,
        @Column("target_replay_count") @Nullable Integer targetReplayCount,
        @Column("writer_schema_id") @Nullable Integer writerSchemaId,
        @Column("datum_bytes") @Nullable ByteBuffer datumBytes,
        @Column("delivery_attempt_count") @Nullable Integer deliveryAttemptCount,
        @Column("replay_datum_size") @Nullable Integer replayDatumSize,
        @Column("replay_counters_valid") @Nullable Boolean replayCountersValid,
        @Column("dead_lettered_at") @Nullable Instant deadLetteredAt,
        @Column("expires_epoch_second") @Nullable Long expiresEpochSecond,
        @Column("expires_nano") @Nullable Integer expiresNano
) {

    @PersistenceCreator
    public DeadLetterOccurrence {
        if (Objects.nonNull(datumBytes)) {
            datumBytes = ByteBuffer.wrap(copyBytes(datumBytes)).asReadOnlyBuffer();
        }
    }

    public DeadLetterOccurrence(
            UUID occurrenceId,
            DeliveryKey deliveryKey,
            int replayCount,
            StoredWebhookEnvelope storedWebhookEnvelope,
            int deliveryAttemptCount,
            int replayDatumSize,
            boolean replayCountersValid,
            Instant deadLetteredAt,
            Instant expiresAt
    ) {
        this(
                DeadLetterOccurrenceKey.canonical(deliveryKey, replayCount),
                occurrenceId,
                null,
                null,
                null,
                null,
                storedWebhookEnvelope.writerSchemaId(),
                ByteBuffer.wrap(storedWebhookEnvelope.datumBytes()),
                deliveryAttemptCount,
                replayDatumSize,
                replayCountersValid,
                deadLetteredAt,
                expiresAt.getEpochSecond(),
                expiresAt.getNano()
        );
    }

    @Override
    public @Nullable ByteBuffer datumBytes() {
        return Objects.isNull(this.datumBytes) ? null : this.datumBytes.asReadOnlyBuffer();
    }

    public DeliveryKey deliveryKey() {
        return new DeliveryKey(this.deadLetterOccurrenceKey.keyTenantId(), this.deadLetterOccurrenceKey.rowId(), this.deadLetterOccurrenceKey.keyEndpointId());
    }

    public int replayCount() {
        return this.deadLetterOccurrenceKey.replayCount();
    }

    public Instant expiresAt() {
        if (Objects.isNull(this.expiresEpochSecond) || Objects.isNull(this.expiresNano) || this.expiresNano < 0 || this.expiresNano >= 1_000_000_000) {
            throw new IllegalArgumentException("Invalid dead-letter occurrence deadline");
        }
        return Instant.ofEpochSecond(this.expiresEpochSecond, this.expiresNano);
    }

    public StoredWebhookEnvelope storedWebhookEnvelope() {
        int schemaId = Objects.isNull(this.writerSchemaId) ? 0 : this.writerSchemaId;
        return new StoredWebhookEnvelope(schemaId, Objects.isNull(this.datumBytes) ? null : copyBytes(this.datumBytes));
    }

    private static byte[] copyBytes(ByteBuffer byteBuffer) {
        ByteBuffer duplicateByteBuffer = byteBuffer.duplicate();
        byte[] bytes = new byte[duplicateByteBuffer.remaining()];
        duplicateByteBuffer.get(bytes);
        return bytes;
    }
}
