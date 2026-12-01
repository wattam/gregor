package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataTypes;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.service.DeadLetterRetention;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Objects;
import java.util.OptionalInt;

@Repository
@RequiredArgsConstructor
public class DeadLetterOccurrenceWriter {

    private static final int OCCURRENCE_TTL_INDEX = 9;
    private static final int LOCATOR_TTL_INDEX = 4;

    private final ObjectProvider<CassandraStore> cassandraStores;
    private final DeadLetterRetention deadLetterRetention;

    public void insertIfAbsent(DeadLetterOccurrence deadLetterOccurrence) {
        Instant expiresAt = deadLetterOccurrence.expiresAt();
        if (!this.deadLetterRetention.isRetained(expiresAt)) {
            return;
        }

        CassandraStore cassandraStore = this.cassandraStores.getObject();
        int bucket = DeadLetterOccurrenceIds.bucketForEvent(deadLetterOccurrence.eventId());
        BoundStatementBuilder occurrenceInsert;
        BoundStatementBuilder locatorInsert;
        try {
            StoredWebhookEnvelope storedWebhookEnvelope = deadLetterOccurrence.storedWebhookEnvelope();
            occurrenceInsert = cassandraStore
                    .insertOccurrence()
                    .boundStatementBuilder()
                    .setInt("bucket", bucket)
                    .setUuid("row_id", deadLetterOccurrence.eventId())
                    .setInt("replay_count", deadLetterOccurrence.replayCount())
                    .setUuid("occurrence_id", deadLetterOccurrence.occurrenceId())
                    .setInt("writer_schema_id", storedWebhookEnvelope.writerSchemaId())
                    .setByteBuffer("datum_bytes", ByteBuffer.wrap(storedWebhookEnvelope.datumBytes()))
                    .setInstant("dead_lettered_at", deadLetterOccurrence.deadLetteredAt())
                    .setLong("expires_epoch_second", expiresAt.getEpochSecond())
                    .setInt("expires_nano", expiresAt.getNano());
            locatorInsert = cassandraStore
                    .insertLocator()
                    .boundStatementBuilder()
                    .setInt("bucket", bucket)
                    .setUuid("row_id", deadLetterOccurrence.occurrenceId())
                    .setUuid("event_id", deadLetterOccurrence.eventId())
                    .setInt("target_replay_count", deadLetterOccurrence.replayCount());
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }

        OptionalInt ttlSeconds = this.deadLetterRetention.ttlSeconds(expiresAt);
        if (ttlSeconds.isEmpty()) {
            return;
        }
        WriteResult writeResult;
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
            writeResult = classify(cassandraStore.execute(batchStatement), deadLetterOccurrence);
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }

        switch (writeResult) {
            case CONFIRMED -> {
            }
            case COLLISION -> throw new IllegalStateException("Dead-letter occurrence ID collision");
            case UNCONFIRMED -> throw notConfirmed();
        }
    }

    private static WriteResult classify(ResultSet resultSet, DeadLetterOccurrence deadLetterOccurrence) {
        ColumnDefinitions columnDefinitions = resultSet.getColumnDefinitions();
        int appliedIndex = columnDefinitions.firstIndexOf("[applied]");
        if (appliedIndex < 0 || !Objects.equals(columnDefinitions.get(appliedIndex).getType(), DataTypes.BOOLEAN)) {
            return WriteResult.UNCONFIRMED;
        }
        Row firstRow = resultSet.one();
        if (Objects.isNull(firstRow) || firstRow.isNull(appliedIndex)) {
            return WriteResult.UNCONFIRMED;
        }
        if (firstRow.getBoolean(appliedIndex)) {
            return WriteResult.CONFIRMED;
        }
        boolean duplicate = false;
        for (Row row = firstRow; Objects.nonNull(row); row = resultSet.one()) {
            if (row.isNull(appliedIndex) || row.getBoolean(appliedIndex) || row.isNull("row_kind") || row.isNull("replay_count")) {
                continue;
            }
            int rowKind = row.getByte("row_kind");
            int replayCount = row.getInt("replay_count");
            if (rowKind == 1 && replayCount == -1 && Objects.equals(row.getUuid("row_id"), deadLetterOccurrence.occurrenceId())) {
                if (!Objects.equals(row.getUuid("event_id"), deadLetterOccurrence.eventId()) || row.isNull("target_replay_count") || row.getInt("target_replay_count") != deadLetterOccurrence.replayCount()) {
                    return WriteResult.COLLISION;
                }
            } else if (rowKind == 0 && replayCount == deadLetterOccurrence.replayCount() && Objects.equals(row.getUuid("row_id"), deadLetterOccurrence.eventId()) && Objects.nonNull(row.getUuid("occurrence_id"))) {
                duplicate = true;
            }
        }
        return duplicate ? WriteResult.CONFIRMED : WriteResult.UNCONFIRMED;
    }

    private static IllegalStateException notConfirmed() {
        return new IllegalStateException("Dead-letter occurrence persistence not confirmed");
    }

    private enum WriteResult {CONFIRMED, COLLISION, UNCONFIRMED}
}
