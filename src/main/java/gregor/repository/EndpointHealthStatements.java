package gregor.repository;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;

record EndpointHealthStatements(PreparedStatement select, PreparedStatement insert, PreparedStatement replace) {

    static EndpointHealthStatements prepare(CqlSession cqlSession, String endpointHealthTable) {
        return new EndpointHealthStatements(
                cqlSession.prepare(
                        """
                        SELECT revision, state, transitioned_at, newest_attempted_at, consecutive_failures, consecutive_successes, signals
                        FROM %s WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id
                        """.formatted(endpointHealthTable)
                ),
                cqlSession.prepare(
                        """
                        INSERT INTO %s (
                            tenant_id, endpoint_id, revision, state, transitioned_at, newest_attempted_at, consecutive_failures, consecutive_successes, signals
                        ) VALUES (
                            :tenant_id, :endpoint_id, :revision, :state, :transitioned_at, :newest_attempted_at, :consecutive_failures, :consecutive_successes, :signals
                        ) IF NOT EXISTS
                        """.formatted(endpointHealthTable)
                ),
                cqlSession.prepare(
                        """
                        UPDATE %s SET revision = :revision, state = :state, transitioned_at = :transitioned_at, newest_attempted_at = :newest_attempted_at,
                            consecutive_failures = :consecutive_failures, consecutive_successes = :consecutive_successes, signals = :signals
                        WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id
                        IF revision = :expected_revision
                        """.formatted(endpointHealthTable)
                )
        );
    }
}
