package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeadLetterOccurrenceKey;
import gregor.service.DeadLetterRetention;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.data.cassandra.core.query.Criteria;
import org.springframework.data.cassandra.core.query.Query;
import org.springframework.util.Assert;

import java.time.Instant;
import java.util.Iterator;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.stream.Stream;

@RequiredArgsConstructor
public class DeadLetterOccurrenceOperationsImpl extends AbstractFirstWriteMethods<DeadLetterOccurrence> implements DeadLetterOccurrenceOperations {

    private static final int OCCURRENCE_TTL_INDEX = 9;
    private static final int LOCATOR_TTL_INDEX = 4;

    private final CassandraTemplate cassandraTemplate;
    private final ObjectProvider<CassandraStore> cassandraStores;
    private final DeadLetterRetention deadLetterRetention;

    @Override
    public Optional<DeadLetterOccurrence> findById(UUID occurrenceId) {
        Assert.notNull(occurrenceId, "The given id must not be null");
        try {
            DeadLetterOccurrenceKey locatorKey = DeadLetterOccurrenceKey.locator(occurrenceId);
            DeadLetterOccurrence locator = this.cassandraTemplate.selectOneById(locatorKey, DeadLetterOccurrence.class);
            if (Objects.isNull(locator)) {
                return Optional.empty();
            }
            UUID eventId = Objects.requireNonNull(locator.locatorEventId());
            int replayCount = Objects.requireNonNull(locator.targetReplayCount());
            if (replayCount < 0 || Objects.equals(eventId, occurrenceId) || DeadLetterOccurrenceIds.bucketForEvent(eventId) != locatorKey.bucket()) {
                throw lookupFailed();
            }
            return this.findRetainedCanonical(eventId, replayCount).filter(deadLetterOccurrence -> Objects.equals(occurrenceId, deadLetterOccurrence.occurrenceId()));
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    @Override
    public Optional<DeadLetterOccurrence> findByEventIdAndReplayCount(UUID eventId, int replayCount) {
        try {
            return this.findRetainedCanonical(eventId, replayCount);
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    @Override
    public Optional<DeadLetterOccurrence> findFirstByEventIdOrderByReplayCountDesc(UUID eventId) {
        try (Stream<DeadLetterOccurrence> deadLetterOccurrences = this.cassandraTemplate.stream(latestQuery(eventId), DeadLetterOccurrence.class)) {
            Iterator<DeadLetterOccurrence> iterator = deadLetterOccurrences.iterator();
            while (iterator.hasNext()) {
                Optional<DeadLetterOccurrence> retainedOccurrence = this.retained(iterator.next());
                if (retainedOccurrence.isPresent()) {
                    return retainedOccurrence;
                }
            }
            return Optional.empty();
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    private static Query latestQuery(UUID eventId) {
        return Query.query(
                Criteria.where("deadLetterOccurrenceKey.bucket").is(DeadLetterOccurrenceIds.bucketForEvent(eventId)),
                Criteria.where("deadLetterOccurrenceKey.rowKind").is((byte) 0),
                Criteria.where("deadLetterOccurrenceKey.rowId").is(eventId)
        );
    }

    private @Nullable DeadLetterOccurrence readCanonical(UUID eventId, int replayCount) {
        return this.cassandraTemplate.selectOneById(DeadLetterOccurrenceKey.canonical(eventId, replayCount), DeadLetterOccurrence.class);
    }

    private Optional<DeadLetterOccurrence> findRetainedCanonical(UUID eventId, int replayCount) {
        DeadLetterOccurrence deadLetterOccurrence = this.readCanonical(eventId, replayCount);
        return Objects.isNull(deadLetterOccurrence) ? Optional.empty() : this.retained(deadLetterOccurrence);
    }

    private Optional<DeadLetterOccurrence> retained(DeadLetterOccurrence deadLetterOccurrence) {
        if (!this.deadLetterRetention.isRetained(deadLetterOccurrence.expiresAt())) {
            return Optional.empty();
        }
        validateCanonicalPayload(deadLetterOccurrence);
        return Optional.of(deadLetterOccurrence);
    }

    private static void validateCanonicalPayload(DeadLetterOccurrence deadLetterOccurrence) {
        Objects.requireNonNull(deadLetterOccurrence.occurrenceId());
        Objects.requireNonNull(deadLetterOccurrence.deadLetteredAt());
        Objects.requireNonNull(deadLetterOccurrence.replayAccepted());
        deadLetterOccurrence.storedWebhookEnvelope();
    }

    @Override
    protected Optional<DeadLetterOccurrence> write(DeadLetterOccurrence deadLetterOccurrence) {
        Optional<ResultSet> resultSet = this.insertBatch(deadLetterOccurrence);
        if (resultSet.isEmpty()) {
            return Optional.empty();
        }

        WriteResult writeResult;
        try {
            writeResult = classify(resultSet.orElseThrow(), deadLetterOccurrence);
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }
        return switch (writeResult.writeOutcome()) {
            case APPLIED, DUPLICATE -> this.confirmWrite(deadLetterOccurrence, writeResult);
            case COLLISION -> throw new IllegalStateException("Dead-letter occurrence ID collision");
            case UNCONFIRMED -> throw notConfirmed();
        };
    }

    private Optional<ResultSet> insertBatch(DeadLetterOccurrence deadLetterOccurrence) {
        Instant expiresAt = validateCandidate(deadLetterOccurrence);
        if (!this.deadLetterRetention.isRetained(expiresAt)) {
            return Optional.empty();
        }

        DeadLetterOccurrenceKey canonicalKey = deadLetterOccurrence.deadLetterOccurrenceKey();
        CassandraStore cassandraStore;
        BoundStatementBuilder occurrenceInsert;
        BoundStatementBuilder locatorInsert;
        try {
            cassandraStore = this.cassandraStores.getObject();
            occurrenceInsert = cassandraStore
                    .insertOccurrence()
                    .boundStatementBuilder()
                    .setInt("bucket", canonicalKey.bucket())
                    .setUuid("row_id", canonicalKey.rowId())
                    .setInt("replay_count", canonicalKey.replayCount())
                    .setUuid("occurrence_id", deadLetterOccurrence.occurrenceId())
                    .setInt("writer_schema_id", Objects.requireNonNull(deadLetterOccurrence.writerSchemaId()))
                    .setByteBuffer("datum_bytes", deadLetterOccurrence.datumBytes())
                    .setInstant("dead_lettered_at", deadLetterOccurrence.deadLetteredAt())
                    .setLong("expires_epoch_second", expiresAt.getEpochSecond())
                    .setInt("expires_nano", expiresAt.getNano());
            locatorInsert = cassandraStore
                    .insertLocator()
                    .boundStatementBuilder()
                    .setInt("bucket", canonicalKey.bucket())
                    .setUuid("row_id", deadLetterOccurrence.occurrenceId())
                    .setUuid("event_id", canonicalKey.rowId())
                    .setInt("target_replay_count", canonicalKey.replayCount());
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }

        OptionalInt ttlSeconds = this.deadLetterRetention.ttlSeconds(expiresAt);
        if (ttlSeconds.isEmpty()) {
            return Optional.empty();
        }
        try {
            BatchStatement batchStatement = BatchStatement
                    .builder(DefaultBatchType.LOGGED)
                    .addStatement(occurrenceInsert.setInt(OCCURRENCE_TTL_INDEX, ttlSeconds.getAsInt()).build())
                    .addStatement(locatorInsert.setInt(LOCATOR_TTL_INDEX, ttlSeconds.getAsInt()).build())
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                    .setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL)
                    .setTracing(false)
                    .setIdempotence(false)
                    .build();
            return Optional.of(cassandraStore.execute(batchStatement));
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }
    }

    private static Instant validateCandidate(DeadLetterOccurrence deadLetterOccurrence) {
        try {
            DeadLetterOccurrenceKey canonicalKey = Objects.requireNonNull(deadLetterOccurrence.deadLetterOccurrenceKey());
            UUID eventId = Objects.requireNonNull(canonicalKey.rowId());
            UUID occurrenceId = Objects.requireNonNull(deadLetterOccurrence.occurrenceId());
            int eventBucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
            if (canonicalKey.rowKind() != 0 || canonicalKey.replayCount() < 0 || canonicalKey.bucket() != eventBucket || Objects.equals(occurrenceId, eventId) || DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId) != eventBucket) {
                throw new IllegalArgumentException();
            }
            Objects.requireNonNull(deadLetterOccurrence.deadLetteredAt());
            Instant expiresAt = deadLetterOccurrence.expiresAt();
            deadLetterOccurrence.storedWebhookEnvelope();
            return expiresAt;
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("Invalid dead-letter occurrence candidate");
        }
    }

    private static WriteResult classify(ResultSet resultSet, DeadLetterOccurrence deadLetterOccurrence) {
        ConditionalWriteResult conditionalWriteResult = ConditionalWriteResult.read(resultSet);
        if (conditionalWriteResult.applied()) {
            return new WriteResult(WriteOutcome.APPLIED, deadLetterOccurrence.occurrenceId());
        }

        int bucket = deadLetterOccurrence.deadLetterOccurrenceKey().bucket();
        UUID storedOccurrenceId = null;
        boolean malformed = false;
        int appliedIndex = conditionalWriteResult.appliedIndex();
        for (Row row = conditionalWriteResult.firstRow(); Objects.nonNull(row); row = resultSet.one()) {
            try {
                if (row.isNull("bucket") || row.getInt("bucket") != bucket || row.isNull("row_kind") || row.isNull("replay_count")) {
                    malformed = true;
                    continue;
                }
                int rowKind = row.getByte("row_kind");
                int replayCount = row.getInt("replay_count");
                UUID rowId = Objects.requireNonNull(row.getUuid("row_id"));
                if (row.isNull(appliedIndex) || row.getBoolean(appliedIndex)) {
                    malformed = true;
                } else if (rowKind == 1 && replayCount == -1 && Objects.equals(rowId, deadLetterOccurrence.occurrenceId())) {
                    UUID targetEventId = Objects.requireNonNull(row.getUuid("event_id"));
                    if (row.isNull("target_replay_count") || row.getInt("target_replay_count") < 0) {
                        malformed = true;
                    } else if (!Objects.equals(targetEventId, deadLetterOccurrence.eventId()) || row.getInt("target_replay_count") != deadLetterOccurrence.replayCount()) {
                        return new WriteResult(WriteOutcome.COLLISION, null);
                    }
                } else if (rowKind == 0 && replayCount == deadLetterOccurrence.replayCount() && Objects.equals(rowId, deadLetterOccurrence.eventId())) {
                    UUID occurrenceId = Objects.requireNonNull(row.getUuid("occurrence_id"));
                    malformed |= Objects.nonNull(storedOccurrenceId) && !Objects.equals(storedOccurrenceId, occurrenceId);
                    storedOccurrenceId = occurrenceId;
                }
            } catch (RuntimeException exception) {
                // A malformed row cannot prevent a later foreign locator from proving a collision.
                malformed = true;
            }
        }
        return !malformed && Objects.nonNull(storedOccurrenceId) ? new WriteResult(WriteOutcome.DUPLICATE, storedOccurrenceId) : new WriteResult(WriteOutcome.UNCONFIRMED, null);
    }

    private Optional<DeadLetterOccurrence> confirmWrite(DeadLetterOccurrence deadLetterOccurrence, WriteResult writeResult) {
        try {
            DeadLetterOccurrence storedOccurrence = this.readCanonical(deadLetterOccurrence.eventId(), deadLetterOccurrence.replayCount());
            if (Objects.isNull(storedOccurrence) || !Objects.equals(writeResult.expectedOccurrenceId(), storedOccurrence.occurrenceId())) {
                throw notConfirmed();
            }
            if (Objects.equals(writeResult.writeOutcome(), WriteOutcome.DUPLICATE)) {
                return this.retained(storedOccurrence);
            }
            storedOccurrence.expiresAt();
            validateCanonicalPayload(storedOccurrence);
            return Optional.of(storedOccurrence);
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }
    }

    private static IllegalStateException notConfirmed() {
        return new IllegalStateException("Dead-letter occurrence persistence not confirmed");
    }

    private static IllegalStateException lookupFailed() {
        return new IllegalStateException("Dead-letter occurrence lookup failed");
    }

    private enum WriteOutcome {APPLIED, DUPLICATE, COLLISION, UNCONFIRMED}

    private record WriteResult(WriteOutcome writeOutcome, @Nullable UUID expectedOccurrenceId) {}
}
