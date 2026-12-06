package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.component.Interrupts;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeadLetterOccurrenceKey;
import gregor.entity.ReplayCommand;
import gregor.service.DeadLetterRetention;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class ReplayCommandRepository {

    private static final String PENDING = "pending";

    private final ObjectProvider<CassandraStore> cassandraStores;
    private final DeadLetterRetention deadLetterRetention;

    public enum Admission {ACCEPTED, NOT_FOUND, CONFLICT}

    public Admission admit(DeadLetterOccurrence deadLetterOccurrence, UUID replayCommandId, int nextReplayCount) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            ReplayCommandStatements replayCommandStatements = cassandraStore.replayCommandStatements();
            UUID occurrenceId = Objects.requireNonNull(deadLetterOccurrence.occurrenceId());
            DeadLetterOccurrenceKey locatorKey = DeadLetterOccurrenceKey.locator(occurrenceId);
            DeadLetterOccurrenceKey commandKey = DeadLetterOccurrenceKey.command(occurrenceId);
            Instant expiresAt = deadLetterOccurrence.expiresAt();
            // Leave both guard assignments UNSET so checking the rows does not rewrite their expiring cells.
            BatchStatement batchStatement = BatchStatement
                    .builder(DefaultBatchType.LOGGED)
                    .addStatement(bindSnapshot(replayCommandStatements.guardCanonical(), deadLetterOccurrence, expiresAt)
                                          .setInt("replay_datum_size", Objects.requireNonNull(deadLetterOccurrence.replayDatumSize()))
                                          .setInstant("dead_lettered_at", deadLetterOccurrence.deadLetteredAt())
                                          .build())
                    .addStatement(bindSource(replayCommandStatements.guardLocator(), deadLetterOccurrence).setUuid("zero", locatorKey.keyTenantId()).build())
                    .addStatement(bindSnapshot(replayCommandStatements.insertCommand(), deadLetterOccurrence, expiresAt)
                                          .setUuid("zero", commandKey.keyTenantId())
                                          .setUuid("command_id", replayCommandId)
                                          .setInt("next_generation", nextReplayCount)
                                          .build())
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                    .setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL)
                    .setTracing(false)
                    .setIdempotence(false)
                    .build();
            if (!this.deadLetterRetention.isRetained(expiresAt)) {
                return Admission.NOT_FOUND;
            }
            ResultSet resultSet = cassandraStore.execute(batchStatement);
            return classifyAdmission(resultSet, deadLetterOccurrence, locatorKey, commandKey, nextReplayCount);
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw admissionNotConfirmed();
        }
    }

    public Iterable<Row> pendingRows() {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            BoundStatement boundStatement = cassandraStore.replayCommandStatements().selectPending().bind().setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).setPageSize(32);
            return cassandraStore.execute(boundStatement);
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw new IllegalStateException("Pending replay command read failed");
        }
    }

    public ReplayCommand readPending(Row row) {
        try {
            DeadLetterOccurrenceKey rowKey = DeadLetterOccurrenceRows.readKey(row);
            UUID occurrenceId = rowKey.rowId();
            DeliveryKey deliveryKey = DeadLetterOccurrenceRows.readTarget(row);
            int sourceReplayCount = DeadLetterOccurrenceRows.readInt(row, "target_replay_count");
            int replayCount = DeadLetterOccurrenceRows.readInt(row, "command_replay_count");
            int deliveryAttemptCount = DeadLetterOccurrenceRows.readInt(row, "delivery_attempt_count");
            if (!Objects.equals(rowKey, DeadLetterOccurrenceKey.command(occurrenceId))
                    || Objects.equals(occurrenceId, deliveryKey.eventId())
                    || DeadLetterOccurrenceIds.bucketForEvent(deliveryKey.eventId()) != rowKey.bucket()
                    || sourceReplayCount < 0
                    || replayCount != Math.incrementExact(sourceReplayCount)
                    || deliveryAttemptCount < 0) {
                throw new IllegalArgumentException();
            }
            UUID replayCommandId = Objects.requireNonNull(row.getUuid("replay_command_id"));
            int writerSchemaId = DeadLetterOccurrenceRows.readInt(row, "writer_schema_id");
            ByteBuffer datumByteBuffer = Objects.requireNonNull(row.getByteBuffer("datum_bytes")).duplicate();
            byte[] datumBytes = new byte[datumByteBuffer.remaining()];
            datumByteBuffer.get(datumBytes);
            return new ReplayCommand(occurrenceId, replayCommandId, deliveryKey, sourceReplayCount, replayCount, deliveryAttemptCount, new StoredWebhookEnvelope(writerSchemaId, datumBytes));
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw new IllegalStateException("Invalid pending replay command");
        }
    }

    public void markPublished(ReplayCommand replayCommand, Instant publishedAt) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            DeadLetterOccurrenceKey commandKey = DeadLetterOccurrenceKey.command(replayCommand.occurrenceId());
            BoundStatement boundStatement = cassandraStore
                    .replayCommandStatements()
                    .markPublished()
                    .boundStatementBuilder()
                    .setInt("bucket", commandKey.bucket())
                    .setUuid("occurrence", commandKey.rowId())
                    .setUuid("zero", commandKey.keyTenantId())
                    .setUuid("command_id", replayCommand.replayCommandId())
                    .setInstant("published_at", publishedAt)
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                    .setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL)
                    .setTracing(false)
                    .setIdempotence(false)
                    .build();
            ResultSet resultSet = cassandraStore.execute(boundStatement);
            if (ConditionalWriteResult.read(resultSet).applied() && Objects.isNull(resultSet.one())) {
                return;
            }
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
        }
        throw new IllegalStateException("Replay publication confirmation not confirmed");
    }

    private static BoundStatementBuilder bindSource(PreparedStatement preparedStatement, DeadLetterOccurrence deadLetterOccurrence) {
        DeliveryKey deliveryKey = deadLetterOccurrence.deliveryKey();
        return preparedStatement
                .boundStatementBuilder()
                .setInt("bucket", deadLetterOccurrence.deadLetterOccurrenceKey().bucket())
                .setUuid("occurrence", deadLetterOccurrence.occurrenceId())
                .setUuid("tenant", deliveryKey.tenantId())
                .setUuid("event", deliveryKey.eventId())
                .setUuid("endpoint", deliveryKey.endpointId())
                .setInt("source_generation", deadLetterOccurrence.replayCount());
    }

    private static BoundStatementBuilder bindSnapshot(PreparedStatement preparedStatement, DeadLetterOccurrence deadLetterOccurrence, Instant expiresAt) {
        return bindSource(preparedStatement, deadLetterOccurrence)
                .setLong("expires_sec", expiresAt.getEpochSecond())
                .setInt("expires_nano", expiresAt.getNano())
                .setInt("schema_id", Objects.requireNonNull(deadLetterOccurrence.writerSchemaId()))
                .setByteBuffer("datum", deadLetterOccurrence.datumBytes())
                .setInt("attempts", Objects.requireNonNull(deadLetterOccurrence.deliveryAttemptCount()));
    }

    private static Admission classifyAdmission(ResultSet resultSet, DeadLetterOccurrence deadLetterOccurrence, DeadLetterOccurrenceKey locatorKey, DeadLetterOccurrenceKey commandKey, int nextReplayCount) {
        ConditionalWriteResult conditionalWriteResult = ConditionalWriteResult.read(resultSet);
        if (conditionalWriteResult.applied()) {
            if (Objects.nonNull(resultSet.one())) {
                throw admissionNotConfirmed();
            }
            return Admission.ACCEPTED;
        }
        if (resultSet.getColumnDefinitions().size() == 1) {
            // Cassandra returns just [applied]=false when all conditional rows are absent.
            if (Objects.nonNull(resultSet.one())) {
                throw admissionNotConfirmed();
            }
            return Admission.NOT_FOUND;
        }

        DeadLetterOccurrenceKey canonicalKey = deadLetterOccurrence.deadLetterOccurrenceKey();
        Map<DeadLetterOccurrenceKey, Row> rowsByKey = new HashMap<>();
        for (Row row = conditionalWriteResult.firstRow(); Objects.nonNull(row); row = resultSet.one()) {
            if (row.isNull(conditionalWriteResult.appliedIndex()) || row.getBoolean(conditionalWriteResult.appliedIndex())) {
                throw admissionNotConfirmed();
            }
            DeadLetterOccurrenceKey rowKey = DeadLetterOccurrenceRows.readKey(row);
            if ((!Objects.equals(rowKey, canonicalKey) && !Objects.equals(rowKey, locatorKey) && !Objects.equals(rowKey, commandKey)) || Objects.nonNull(rowsByKey.putIfAbsent(rowKey, row))) {
                throw admissionNotConfirmed();
            }
        }

        Row canonical = rowsByKey.get(canonicalKey);
        Row locator = rowsByKey.get(locatorKey);
        if (Objects.isNull(canonical) || Objects.isNull(locator) || !matchesCanonical(canonical, deadLetterOccurrence) || hasMismatchedTarget(locator, deadLetterOccurrence)) {
            return Admission.NOT_FOUND;
        }
        Row command = rowsByKey.get(commandKey);
        if (Objects.nonNull(command) && matchesCommand(command, deadLetterOccurrence, nextReplayCount)) {
            return Admission.CONFLICT;
        }
        throw admissionNotConfirmed();
    }

    private static boolean matchesCanonical(Row row, DeadLetterOccurrence deadLetterOccurrence) {
        return Objects.equals(row.getUuid("occurrence_id"), deadLetterOccurrence.occurrenceId())
                && matchesDeadline(row, deadLetterOccurrence)
                && matchesPayload(row, deadLetterOccurrence)
                && matchesInt(row, "replay_datum_size", Objects.requireNonNull(deadLetterOccurrence.replayDatumSize()))
                && !row.isNull("replay_counters_valid")
                && row.getBoolean("replay_counters_valid")
                && Objects.equals(row.getInstant("dead_lettered_at"), deadLetterOccurrence.deadLetteredAt());
    }

    private static boolean matchesDeadline(Row row, DeadLetterOccurrence deadLetterOccurrence) {
        return !row.isNull("expires_epoch_second")
                && row.getLong("expires_epoch_second") == Objects.requireNonNull(deadLetterOccurrence.expiresEpochSecond())
                && matchesInt(row, "expires_nano", Objects.requireNonNull(deadLetterOccurrence.expiresNano()));
    }

    private static boolean hasMismatchedTarget(Row row, DeadLetterOccurrence deadLetterOccurrence) {
        DeliveryKey deliveryKey = deadLetterOccurrence.deliveryKey();
        return !Objects.equals(row.getUuid("target_tenant_id"), deliveryKey.tenantId())
                || !Objects.equals(row.getUuid("target_event_id"), deliveryKey.eventId())
                || !Objects.equals(row.getUuid("target_endpoint_id"), deliveryKey.endpointId())
                || !matchesInt(row, "target_replay_count", deadLetterOccurrence.replayCount());
    }

    private static boolean matchesInt(Row row, String columnName, int value) {
        return !row.isNull(columnName) && row.getInt(columnName) == value;
    }

    private static boolean matchesCommand(Row row, DeadLetterOccurrence deadLetterOccurrence, int nextReplayCount) {
        if (Objects.isNull(row.getUuid("replay_command_id")) || hasMismatchedTarget(row, deadLetterOccurrence) || !matchesDeadline(row, deadLetterOccurrence) || !matchesInt(row, "command_replay_count", nextReplayCount)) {
            return false;
        }
        String pendingState = row.getString("pending_state");
        return row.isNull("published_at") ? Objects.equals(pendingState, PENDING) && matchesPayload(row, deadLetterOccurrence) : Objects.isNull(pendingState);
    }

    private static boolean matchesPayload(Row row, DeadLetterOccurrence deadLetterOccurrence) {
        return matchesInt(row, "writer_schema_id", Objects.requireNonNull(deadLetterOccurrence.writerSchemaId()))
                && Objects.equals(row.getByteBuffer("datum_bytes"), deadLetterOccurrence.datumBytes())
                && matchesInt(row, "delivery_attempt_count", Objects.requireNonNull(deadLetterOccurrence.deliveryAttemptCount()));
    }

    private static IllegalStateException admissionNotConfirmed() {
        return new IllegalStateException("Replay admission not confirmed");
    }
}
