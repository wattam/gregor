package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.service.DeadLetterRetention;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;
import org.springframework.util.Assert;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class DeadLetterOccurrenceRepository {

    private final ObjectProvider<CassandraStore> cassandraStores;
    private final DeadLetterRetention deadLetterRetention;

    public Optional<DeadLetterOccurrence> findById(UUID occurrenceId) {
        Assert.notNull(occurrenceId, "The given id must not be null");
        CassandraStore cassandraStore = this.cassandraStores.getObject();
        try {
            int bucket = DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId);
            Row locator = execute(cassandraStore, cassandraStore.selectLocator().bind(bucket, occurrenceId)).one();
            if (Objects.isNull(locator)) {
                return Optional.empty();
            }
            UUID eventId = Objects.requireNonNull(locator.getUuid("event_id"));
            if (locator.isNull("target_replay_count")) {
                throw lookupFailed();
            }
            return this.findCanonical(cassandraStore, eventId, locator.getInt("target_replay_count")).filter(deadLetterOccurrence -> Objects.equals(occurrenceId, deadLetterOccurrence.occurrenceId()));
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    public Optional<DeadLetterOccurrence> findByEventIdAndReplayCount(UUID eventId, int replayCount) {
        CassandraStore cassandraStore = this.cassandraStores.getObject();
        try {
            return this.findCanonical(cassandraStore, eventId, replayCount);
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    public Optional<DeadLetterOccurrence> findFirstByEventIdOrderByReplayCountDesc(UUID eventId) {
        CassandraStore cassandraStore = this.cassandraStores.getObject();
        try {
            int bucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
            for (Row row : execute(cassandraStore, cassandraStore.selectOccurrences().bind(bucket, eventId))) {
                Optional<DeadLetterOccurrence> retainedOccurrence = this.mapRetained(row, eventId);
                if (retainedOccurrence.isPresent()) {
                    return retainedOccurrence;
                }
            }
            return Optional.empty();
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    private Optional<DeadLetterOccurrence> findCanonical(CassandraStore cassandraStore, UUID eventId, int replayCount) {
        int bucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
        Row row = execute(cassandraStore, cassandraStore.selectOccurrence().bind(bucket, eventId, replayCount)).one();
        return Objects.isNull(row) ? Optional.empty() : this.mapRetained(row, eventId);
    }

    private Optional<DeadLetterOccurrence> mapRetained(Row row, UUID eventId) {
        if (row.isNull("expires_epoch_second") || row.isNull("expires_nano")) {
            throw lookupFailed();
        }
        int expiresNano = row.getInt("expires_nano");
        if (expiresNano < 0 || expiresNano >= 1_000_000_000) {
            throw lookupFailed();
        }
        Instant expiresAt = Instant.ofEpochSecond(row.getLong("expires_epoch_second"), expiresNano);
        if (!this.deadLetterRetention.isRetained(expiresAt)) {
            return Optional.empty();
        }
        if (row.isNull("replay_accepted")) {
            throw lookupFailed();
        }
        ByteBuffer storedByteBuffer = row.getByteBuffer("datum_bytes");
        if (Objects.isNull(storedByteBuffer)) {
            throw lookupFailed();
        }
        ByteBuffer byteBuffer = storedByteBuffer.duplicate();
        byte[] datumBytes = new byte[byteBuffer.remaining()];
        byteBuffer.get(datumBytes);
        return Optional.of(new DeadLetterOccurrence(
                Objects.requireNonNull(row.getUuid("occurrence_id")),
                eventId,
                row.getInt("replay_count"),
                new StoredWebhookEnvelope(row.getInt("writer_schema_id"), datumBytes),
                Objects.requireNonNull(row.getInstant("dead_lettered_at")),
                expiresAt,
                row.getBoolean("replay_accepted")
        ));
    }

    private static ResultSet execute(CassandraStore cassandraStore, BoundStatement boundStatement) {
        return cassandraStore.execute(boundStatement.setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).setTracing(false));
    }

    private static IllegalStateException lookupFailed() {
        return new IllegalStateException("Dead-letter occurrence lookup failed");
    }
}
