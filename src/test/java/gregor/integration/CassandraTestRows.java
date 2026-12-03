package gregor.integration;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.config.properties.CassandraStoreProperties;
import gregor.repository.CassandraStore;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.Strings;
import org.springframework.beans.factory.ObjectProvider;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@RequiredArgsConstructor
final class CassandraTestRows {

    static final String AUDIT_RESULT_COLUMNS = "attempt_number, retry_count, replay_count, outcome, http_status, dead_lettered";

    private final CqlSession cqlSession;
    private final CassandraStoreProperties cassandraStoreProperties;
    private final ObjectProvider<CassandraStore> cassandraStores;

    List<Map<String, Object>> attempts(String eventId, String columns) {
        String cql = "SELECT " + columns + " FROM " + this.table("delivery_attempt") + " WHERE event_id = ?";
        return this.query(cql, UUID.fromString(eventId)).stream().map(CassandraTestRows::columns).toList();
    }

    List<Map<String, Object>> awaitAttempts(String eventId, int expectedCount, String columns) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            List<Map<String, Object>> attemptRows = this.attempts(eventId, columns);
            if (attemptRows.size() == expectedCount) {
                return attemptRows;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Expected " + expectedCount + " attempt rows for event " + eventId);
    }

    int attemptCount(String eventId) {
        return this.attempts(eventId, "attempt_number").size();
    }

    List<Row> canonicalRows(UUID eventId) {
        return this.query(
                "SELECT replay_count, occurrence_id, writer_schema_id, datum_bytes, dead_lettered_at, expires_epoch_second, expires_nano, replay_accepted, TTL(writer_schema_id) AS ttl, WRITETIME(writer_schema_id) AS written_at"
                        + " FROM " + this.table("dead_letter_occurrence")
                        + " WHERE bucket = ? AND row_kind = 0 AND row_id = ?",
                DeadLetterOccurrenceIds.bucketForEvent(eventId),
                eventId
        );
    }

    List<Row> locatorRows(UUID occurrenceId) {
        return this.query(
                "SELECT event_id, target_replay_count, TTL(event_id) AS ttl, WRITETIME(event_id) AS written_at FROM " + this.table("dead_letter_occurrence")
                        + " WHERE bucket = ? AND row_kind = 1 AND row_id = ? AND replay_count = -1",
                DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId),
                occurrenceId
        );
    }

    List<Row> locatorRowsForEvent(UUID eventId) {
        return this.query("SELECT event_id FROM " + this.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 1", DeadLetterOccurrenceIds.bucketForEvent(eventId))
                .stream()
                .filter(row -> Objects.equals(row.getUuid("event_id"), eventId))
                .toList();
    }

    List<Row> query(String cql, Object... values) {
        this.cassandraStores.getObject();
        return this.cqlSession.execute(SimpleStatement.newInstance(cql, values).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)).all();
    }

    String table(String tableName) {
        return CqlIdentifier.fromInternal(this.cassandraStoreProperties.keyspace()).asCql(true) + "." + tableName;
    }

    static String cql(Statement<?> statement) {
        return switch (statement) {
            case BoundStatement boundStatement -> boundStatement.getPreparedStatement().getQuery().stripLeading();
            case SimpleStatement simpleStatement -> simpleStatement.getQuery().stripLeading();
            case null, default -> "";
        };
    }

    static boolean isSelect(Statement<?> statement) {
        return Strings.CI.startsWith(cql(statement), "SELECT");
    }

    private static Map<String, Object> columns(Row row) {
        Map<String, Object> columns = new LinkedHashMap<>();
        row.getColumnDefinitions().forEach(columnDefinition -> {
            CqlIdentifier name = columnDefinition.getName();
            columns.put(name.asInternal(), row.getObject(name));
        });
        return columns;
    }
}
