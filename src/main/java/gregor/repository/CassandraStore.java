package gregor.repository;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Statement;

public record CassandraStore(
        CqlSession cqlSession,
        PreparedStatement insertAttempt,
        PreparedStatement insertOccurrence,
        PreparedStatement insertLocator,
        PreparedStatement selectLocator,
        PreparedStatement selectOccurrence,
        PreparedStatement selectOccurrences
) {

    private static final String OCCURRENCE_COLUMNS = "occurrence_id, replay_count, writer_schema_id, datum_bytes, dead_lettered_at, expires_epoch_second, expires_nano, replay_accepted";

    ResultSet execute(Statement<?> statement) {
        // Spring manages the shared session's lifecycle.
        return this.cqlSession.execute(statement);
    }

    public static CassandraStore initialize(CqlSession cqlSession, String keyspace) {
        String qualifiedKeyspace = CqlIdentifier.fromInternal(keyspace).asCql(true);
        String attempts = qualifiedKeyspace + ".delivery_attempt";
        String occurrences = qualifiedKeyspace + ".dead_letter_occurrence";
        cqlSession.execute(
                """
                CREATE KEYSPACE IF NOT EXISTS %s
                    WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
                    AND durable_writes = true
                """.formatted(qualifiedKeyspace)
        );
        cqlSession.execute(
                """
                CREATE TABLE IF NOT EXISTS %s (
                    event_id uuid, attempt_number int, attempt_id uuid, tenant_id uuid, endpoint_id uuid,
                    event_type text, outcome text, http_status int, latency_ms bigint, attempted_at timestamp,
                    details frozen<map<text, text>>, retry_count int, replay_count int, dead_lettered boolean,
                    PRIMARY KEY ((event_id), attempt_number)
                )
                """.formatted(attempts)
        );
        cqlSession.execute(
                """
                CREATE TABLE IF NOT EXISTS %s (
                    bucket int, row_kind tinyint, row_id uuid, replay_count int,
                    occurrence_id uuid, event_id uuid, target_replay_count int,
                    writer_schema_id int, datum_bytes blob, dead_lettered_at timestamp,
                    expires_epoch_second bigint, expires_nano int, replay_accepted boolean,
                    PRIMARY KEY ((bucket), row_kind, row_id, replay_count)
                ) WITH CLUSTERING ORDER BY (row_kind ASC, row_id ASC, replay_count DESC)
                """.formatted(occurrences)
        );
        return new CassandraStore(
                cqlSession,
                cqlSession.prepare(
                        """
                        INSERT INTO %s (
                            event_id, attempt_number, attempt_id, tenant_id, endpoint_id, event_type, outcome,
                            http_status, latency_ms, attempted_at, details, retry_count, replay_count, dead_lettered
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS
                        """.formatted(attempts)
                ),
                cqlSession.prepare(
                        """
                        INSERT INTO %s (
                            bucket, row_kind, row_id, replay_count, occurrence_id, writer_schema_id, datum_bytes,
                            dead_lettered_at, expires_epoch_second, expires_nano, replay_accepted
                        ) VALUES (?, 0, ?, ?, ?, ?, ?, ?, ?, ?, false) IF NOT EXISTS USING TTL ?
                        """.formatted(occurrences)
                ),
                cqlSession.prepare(
                        """
                        INSERT INTO %s (bucket, row_kind, row_id, replay_count, event_id, target_replay_count)
                        VALUES (?, 1, ?, -1, ?, ?) IF NOT EXISTS USING TTL ?
                        """.formatted(occurrences)
                ),
                cqlSession.prepare("SELECT event_id, target_replay_count FROM %s WHERE bucket = ? AND row_kind = 1 AND row_id = ? AND replay_count = -1".formatted(occurrences)),
                cqlSession.prepare("SELECT %s FROM %s WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = ?".formatted(OCCURRENCE_COLUMNS, occurrences)),
                cqlSession.prepare("SELECT %s FROM %s WHERE bucket = ? AND row_kind = 0 AND row_id = ?".formatted(OCCURRENCE_COLUMNS, occurrences))
        );
    }
}
