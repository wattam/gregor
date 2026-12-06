package gregor.repository;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;

record ReplayCommandStatements(
        PreparedStatement guardCanonical,
        PreparedStatement guardLocator,
        PreparedStatement insertCommand,
        PreparedStatement selectPending,
        PreparedStatement markPublished
) {

    static ReplayCommandStatements prepare(CqlSession cqlSession, String occurrences) {
        return new ReplayCommandStatements(
                cqlSession.prepare(
                        """
                        UPDATE %s SET writer_schema_id = :canonical_noop
                        WHERE bucket = :bucket AND row_kind = 0 AND row_id = :event AND key_tenant_id = :tenant
                            AND key_endpoint_id = :endpoint AND replay_count = :source_generation
                        IF occurrence_id = :occurrence AND expires_epoch_second = :expires_sec AND expires_nano = :expires_nano
                            AND writer_schema_id = :schema_id AND datum_bytes = :datum AND delivery_attempt_count = :attempts
                            AND replay_counters_valid = true AND replay_datum_size = :replay_datum_size AND dead_lettered_at = :dead_lettered_at
                        """.formatted(occurrences)
                ),
                cqlSession.prepare(
                        """
                        UPDATE %s SET target_replay_count = :locator_noop
                        WHERE bucket = :bucket AND row_kind = 1 AND row_id = :occurrence AND key_tenant_id = :zero
                            AND key_endpoint_id = :zero AND replay_count = -1
                        IF target_tenant_id = :tenant AND target_event_id = :event AND target_endpoint_id = :endpoint
                            AND target_replay_count = :source_generation
                        """.formatted(occurrences)
                ),
                cqlSession.prepare(
                        """
                        INSERT INTO %s (
                            bucket, row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count,
                            target_tenant_id, target_event_id, target_endpoint_id, target_replay_count, expires_epoch_second, expires_nano,
                            writer_schema_id, datum_bytes, delivery_attempt_count, replay_command_id, command_replay_count, pending_state
                        ) VALUES (
                            :bucket, 2, :occurrence, :zero, :zero, -1,
                            :tenant, :event, :endpoint, :source_generation, :expires_sec, :expires_nano,
                            :schema_id, :datum, :attempts, :command_id, :next_generation, 'pending'
                        ) IF NOT EXISTS
                        """.formatted(occurrences)
                ),
                cqlSession.prepare(
                        """
                        SELECT bucket, row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count,
                            target_tenant_id, target_event_id, target_endpoint_id, target_replay_count,
                            replay_command_id, command_replay_count, delivery_attempt_count, writer_schema_id, datum_bytes
                        FROM %s WHERE pending_state = 'pending'
                        """.formatted(occurrences)
                ),
                cqlSession.prepare(
                        """
                        UPDATE %s SET pending_state = null, published_at = :published_at, writer_schema_id = null, datum_bytes = null
                        WHERE bucket = :bucket AND row_kind = 2 AND row_id = :occurrence AND key_tenant_id = :zero
                            AND key_endpoint_id = :zero AND replay_count = -1
                        IF replay_command_id = :command_id AND pending_state = 'pending'
                        """.formatted(occurrences)
                )
        );
    }
}
