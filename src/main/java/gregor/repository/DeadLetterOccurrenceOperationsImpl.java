package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.dto.DeliveryKey;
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
@SuppressWarnings("unused")
public class DeadLetterOccurrenceOperationsImpl extends AbstractFirstWriteMethods<DeadLetterOccurrence> implements DeadLetterOccurrenceOperations {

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
            DeliveryKey deliveryKey = new DeliveryKey(Objects.requireNonNull(locator.targetTenantId()), Objects.requireNonNull(locator.targetEventId()), Objects.requireNonNull(locator.targetEndpointId()));
            int replayCount = Objects.requireNonNull(locator.targetReplayCount());
            if (replayCount < 0 || Objects.equals(deliveryKey.eventId(), occurrenceId) || DeadLetterOccurrenceIds.bucketForEvent(deliveryKey.eventId()) != locatorKey.bucket()) {
                throw lookupFailed();
            }
            return this.findRetainedCanonical(deliveryKey, replayCount).filter(deadLetterOccurrence -> Objects.equals(occurrenceId, deadLetterOccurrence.occurrenceId()));
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    @Override
    public Optional<DeadLetterOccurrence> findByDeliveryKeyAndReplayCount(DeliveryKey deliveryKey, int replayCount) {
        try {
            return this.findRetainedCanonical(deliveryKey, replayCount);
        } catch (RuntimeException exception) {
            throw lookupFailed();
        }
    }

    @Override
    public Optional<DeadLetterOccurrence> findLatestByDeliveryKey(DeliveryKey deliveryKey) {
        try (Stream<DeadLetterOccurrence> deadLetterOccurrences = this.cassandraTemplate.stream(latestQuery(deliveryKey), DeadLetterOccurrence.class)) {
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

    private static Query latestQuery(DeliveryKey deliveryKey) {
        return Query.query(
                Criteria.where("deadLetterOccurrenceKey.bucket").is(DeadLetterOccurrenceIds.bucketForEvent(deliveryKey.eventId())),
                Criteria.where("deadLetterOccurrenceKey.rowKind").is((byte) 0),
                Criteria.where("deadLetterOccurrenceKey.rowId").is(deliveryKey.eventId()),
                Criteria.where("deadLetterOccurrenceKey.keyTenantId").is(deliveryKey.tenantId()),
                Criteria.where("deadLetterOccurrenceKey.keyEndpointId").is(deliveryKey.endpointId())
        );
    }

    private @Nullable DeadLetterOccurrence readCanonical(DeadLetterOccurrenceKey deadLetterOccurrenceKey) {
        return this.cassandraTemplate.selectOneById(deadLetterOccurrenceKey, DeadLetterOccurrence.class);
    }

    private Optional<DeadLetterOccurrence> findRetainedCanonical(DeliveryKey deliveryKey, int replayCount) {
        DeadLetterOccurrence deadLetterOccurrence = this.readCanonical(DeadLetterOccurrenceKey.canonical(deliveryKey, replayCount));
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
        Objects.requireNonNull(deadLetterOccurrence.deliveryAttemptCount());
        Objects.requireNonNull(deadLetterOccurrence.replayDatumSize());
        Objects.requireNonNull(deadLetterOccurrence.replayCountersValid());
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
            occurrenceInsert = DeadLetterOccurrenceRows
                    .bindKey(cassandraStore.insertOccurrence().boundStatementBuilder(), canonicalKey)
                    .setUuid("occurrence_id", deadLetterOccurrence.occurrenceId())
                    .setInt("writer_schema_id", Objects.requireNonNull(deadLetterOccurrence.writerSchemaId()))
                    .setByteBuffer("datum_bytes", deadLetterOccurrence.datumBytes())
                    .setInt("delivery_attempt_count", Objects.requireNonNull(deadLetterOccurrence.deliveryAttemptCount()))
                    .setInt("replay_datum_size", Objects.requireNonNull(deadLetterOccurrence.replayDatumSize()))
                    .setBoolean("replay_counters_valid", Objects.requireNonNull(deadLetterOccurrence.replayCountersValid()))
                    .setInstant("dead_lettered_at", deadLetterOccurrence.deadLetteredAt())
                    .setLong("expires_epoch_second", expiresAt.getEpochSecond())
                    .setInt("expires_nano", expiresAt.getNano());
            DeadLetterOccurrenceKey locatorKey = DeadLetterOccurrenceKey.locator(Objects.requireNonNull(deadLetterOccurrence.occurrenceId()));
            locatorInsert = DeadLetterOccurrenceRows
                    .bindKey(cassandraStore.insertLocator().boundStatementBuilder(), locatorKey)
                    .setUuid("target_tenant_id", canonicalKey.keyTenantId())
                    .setUuid("target_event_id", canonicalKey.rowId())
                    .setUuid("target_endpoint_id", canonicalKey.keyEndpointId())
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
                    .addStatement(occurrenceInsert.setInt("ttl_seconds", ttlSeconds.getAsInt()).build())
                    .addStatement(locatorInsert.setInt("ttl_seconds", ttlSeconds.getAsInt()).build())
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
            UUID eventId = deadLetterOccurrence.deliveryKey().eventId();
            UUID occurrenceId = Objects.requireNonNull(deadLetterOccurrence.occurrenceId());
            int eventBucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
            if (canonicalKey.rowKind() != 0 || canonicalKey.replayCount() < 0 || canonicalKey.bucket() != eventBucket || Objects.equals(occurrenceId, eventId) || DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId) != eventBucket) {
                throw new IllegalArgumentException();
            }
            validateCanonicalPayload(deadLetterOccurrence);
            return deadLetterOccurrence.expiresAt();
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("Invalid dead-letter occurrence candidate");
        }
    }

    private static WriteResult classify(ResultSet resultSet, DeadLetterOccurrence deadLetterOccurrence) {
        ConditionalWriteResult conditionalWriteResult = ConditionalWriteResult.read(resultSet);
        if (conditionalWriteResult.applied()) {
            return new WriteResult(WriteOutcome.APPLIED, deadLetterOccurrence.occurrenceId());
        }

        DeadLetterOccurrenceKey canonicalKey = deadLetterOccurrence.deadLetterOccurrenceKey();
        DeadLetterOccurrenceKey locatorKey = DeadLetterOccurrenceKey.locator(Objects.requireNonNull(deadLetterOccurrence.occurrenceId()));
        UUID storedOccurrenceId = null;
        boolean malformed = false;
        int appliedIndex = conditionalWriteResult.appliedIndex();
        for (Row row = conditionalWriteResult.firstRow(); Objects.nonNull(row); row = resultSet.one()) {
            try {
                if (row.isNull(appliedIndex) || row.getBoolean(appliedIndex)) {
                    malformed = true;
                    continue;
                }
                DeadLetterOccurrenceKey rowKey = DeadLetterOccurrenceRows.readKey(row);
                if (Objects.equals(rowKey, locatorKey)) {
                    DeliveryKey targetDeliveryKey = DeadLetterOccurrenceRows.readTarget(row);
                    int targetReplayCount = DeadLetterOccurrenceRows.readInt(row, "target_replay_count");
                    if (targetReplayCount < 0) {
                        malformed = true;
                    } else if (!Objects.equals(targetDeliveryKey, deadLetterOccurrence.deliveryKey()) || targetReplayCount != canonicalKey.replayCount()) {
                        return new WriteResult(WriteOutcome.COLLISION, null);
                    }
                } else if (Objects.equals(rowKey, canonicalKey)) {
                    UUID occurrenceId = Objects.requireNonNull(row.getUuid("occurrence_id"));
                    malformed |= Objects.nonNull(storedOccurrenceId) && !Objects.equals(storedOccurrenceId, occurrenceId);
                    storedOccurrenceId = occurrenceId;
                } else {
                    malformed = true;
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
            DeadLetterOccurrence storedOccurrence = this.readCanonical(deadLetterOccurrence.deadLetterOccurrenceKey());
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
