package gregor.repository;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Statement;

public record CassandraStore(CqlSession cqlSession, PreparedStatement insertOccurrence, PreparedStatement insertLocator, ReplayCommandStatements replayCommandStatements, EndpointHealthStatements endpointHealthStatements, EndpointCircuitBreakerStatements endpointCircuitBreakerStatements, EndpointLifecycleStatements endpointLifecycleStatements) {

    ResultSet execute(Statement<?> statement) {
        // Spring manages the shared session's lifecycle.
        return this.cqlSession.execute(statement);
    }

    public static CassandraStore initialize(CqlSession cqlSession, String keyspace) {
        String qualifiedKeyspace = CqlIdentifier.fromInternal(keyspace).asCql(true);
        initializeSchema(cqlSession, qualifiedKeyspace);
        String occurrences = qualifiedKeyspace + ".dead_letter_occurrence";
        return new CassandraStore(cqlSession, cqlSession.prepare("""
                        INSERT INTO %s (
                            bucket, row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count,
                            occurrence_id, writer_schema_id, datum_bytes, delivery_attempt_count, replay_datum_size, replay_counters_valid,
                            dead_lettered_at, expires_epoch_second, expires_nano
                        ) VALUES (
                            :bucket, :row_kind, :row_id, :key_tenant_id, :key_endpoint_id, :replay_count,
                            :occurrence_id, :writer_schema_id, :datum_bytes, :delivery_attempt_count, :replay_datum_size, :replay_counters_valid,
                            :dead_lettered_at, :expires_epoch_second, :expires_nano
                        ) IF NOT EXISTS USING TTL :ttl_seconds
                        """.formatted(occurrences)), cqlSession.prepare("""
                        INSERT INTO %s (
                            bucket, row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count,
                            target_tenant_id, target_event_id, target_endpoint_id, target_replay_count
                        ) VALUES (
                            :bucket, :row_kind, :row_id, :key_tenant_id, :key_endpoint_id, :replay_count,
                            :target_tenant_id, :target_event_id, :target_endpoint_id, :target_replay_count
                        ) IF NOT EXISTS USING TTL :ttl_seconds
                        """.formatted(occurrences)), ReplayCommandStatements.prepare(cqlSession, occurrences), EndpointHealthStatements.prepare(cqlSession, qualifiedKeyspace + ".endpoint_health"), EndpointCircuitBreakerStatements.prepare(cqlSession, qualifiedKeyspace + ".endpoint_circuit_breaker"), EndpointLifecycleStatements.prepare(cqlSession, qualifiedKeyspace + ".endpoint_lifecycle_transition"));
    }

    private static void initializeSchema(CqlSession cqlSession, String qualifiedKeyspace) {
        String attempts = qualifiedKeyspace + ".delivery_attempt";
        String occurrences = qualifiedKeyspace + ".dead_letter_occurrence";
        cqlSession.execute("""
                CREATE KEYSPACE IF NOT EXISTS %s
                    WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
                    AND durable_writes = true
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE TABLE IF NOT EXISTS %s (
                    tenant_id uuid, event_id uuid, endpoint_id uuid, replay_count int, attempt_number int,
                    attempt_id uuid, event_type text, outcome text, http_status int, latency_ms bigint,
                    attempted_at timestamp, details frozen<map<text, text>>, retry_count int,
                    generation_start_attempt_count int, dead_lettered boolean,
                    PRIMARY KEY ((tenant_id, event_id, endpoint_id), replay_count, attempt_number)
                )
                """.formatted(attempts));
        cqlSession.execute("""
                CREATE TYPE IF NOT EXISTS %s.endpoint_health_signal (
                    event_id uuid, replay_count int, attempt_number int, attempted_at timestamp,
                    outcome text, http_status int, failure_type text
                )
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE TABLE IF NOT EXISTS %s.endpoint_health (
                    tenant_id uuid, endpoint_id uuid, revision bigint, state text, transitioned_at timestamp,
                    newest_attempted_at timestamp, failing_since timestamp, consecutive_failures int, consecutive_successes int,
                    signals frozen<list<frozen<endpoint_health_signal>>>,
                    PRIMARY KEY ((tenant_id, endpoint_id))
                )
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE CUSTOM INDEX IF NOT EXISTS endpoint_health_tenant_id_idx ON %s.endpoint_health (tenant_id) USING 'StorageAttachedIndex'
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE CUSTOM INDEX IF NOT EXISTS endpoint_health_state_idx ON %s.endpoint_health (state) USING 'StorageAttachedIndex'
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE TYPE IF NOT EXISTS %s.endpoint_probe_claim (
                    event_id text, replay_count int, attempt_number int, claim_token uuid, expires_at timestamp
                )
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE TABLE IF NOT EXISTS %s.endpoint_circuit_breaker (
                    tenant_id uuid, endpoint_id uuid, revision bigint, state text,
                    opened_at timestamp, open_until timestamp, closed_at timestamp,
                    probe_claims frozen<list<frozen<endpoint_probe_claim>>>,
                    PRIMARY KEY ((tenant_id, endpoint_id))
                )
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE TABLE IF NOT EXISTS %s.endpoint_lifecycle_transition (
                    tenant_id uuid, endpoint_id uuid, revision bigint, transition_id uuid,
                    from_state text, to_state text, actor text, actor_type text, reason text, transitioned_at timestamp,
                    PRIMARY KEY ((tenant_id, endpoint_id), revision)
                ) WITH CLUSTERING ORDER BY (revision DESC)
                """.formatted(qualifiedKeyspace));
        cqlSession.execute("""
                CREATE TABLE IF NOT EXISTS %s (
                    bucket int, row_kind tinyint, row_id uuid, key_tenant_id uuid, key_endpoint_id uuid, replay_count int,
                    occurrence_id uuid, target_tenant_id uuid, target_event_id uuid, target_endpoint_id uuid, target_replay_count int,
                    writer_schema_id int, datum_bytes blob, delivery_attempt_count int, replay_datum_size int, replay_counters_valid boolean, dead_lettered_at timestamp,
                    expires_epoch_second bigint, expires_nano int,
                    replay_command_id uuid, command_replay_count int, pending_state text, published_at timestamp,
                    PRIMARY KEY ((bucket), row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count)
                ) WITH CLUSTERING ORDER BY (row_kind ASC, row_id ASC, key_tenant_id ASC, key_endpoint_id ASC, replay_count DESC)
                """.formatted(occurrences));
        cqlSession.execute("""
                CREATE CUSTOM INDEX IF NOT EXISTS dead_letter_replay_pending_idx ON %s (pending_state) USING 'StorageAttachedIndex'
                """.formatted(occurrences));
    }
}
