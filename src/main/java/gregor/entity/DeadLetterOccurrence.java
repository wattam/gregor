package gregor.entity;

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
        @Column("event_id") @Nullable UUID locatorEventId,
        @Column("target_replay_count") @Nullable Integer targetReplayCount,
        @Column("writer_schema_id") @Nullable Integer writerSchemaId,
        @Column("datum_bytes") @Nullable ByteBuffer datumBytes,
        @Column("dead_lettered_at") @Nullable Instant deadLetteredAt,
        @Column("expires_epoch_second") @Nullable Long expiresEpochSecond,
        @Column("expires_nano") @Nullable Integer expiresNano,
        @Column("replay_accepted") @Nullable Boolean replayAccepted
) {

    @PersistenceCreator
    public DeadLetterOccurrence {
        if (Objects.nonNull(datumBytes)) {
            datumBytes = ByteBuffer.wrap(copyBytes(datumBytes)).asReadOnlyBuffer();
        }
    }

    public DeadLetterOccurrence(UUID occurrenceId, UUID eventId, int replayCount, StoredWebhookEnvelope storedWebhookEnvelope, Instant deadLetteredAt, Instant expiresAt, boolean replayAccepted) {
        this(
                DeadLetterOccurrenceKey.canonical(eventId, replayCount),
                occurrenceId,
                null,
                null,
                storedWebhookEnvelope.writerSchemaId(),
                ByteBuffer.wrap(storedWebhookEnvelope.datumBytes()),
                deadLetteredAt,
                expiresAt.getEpochSecond(),
                expiresAt.getNano(),
                replayAccepted
        );
    }

    @Override
    public @Nullable ByteBuffer datumBytes() {
        return Objects.isNull(this.datumBytes) ? null : this.datumBytes.asReadOnlyBuffer();
    }

    public UUID eventId() {
        return this.deadLetterOccurrenceKey.rowId();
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
