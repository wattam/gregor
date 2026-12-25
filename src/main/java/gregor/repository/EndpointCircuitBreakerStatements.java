package gregor.repository;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;

record EndpointCircuitBreakerStatements(PreparedStatement select, PreparedStatement insert, PreparedStatement replace) {

    static EndpointCircuitBreakerStatements prepare(CqlSession cqlSession, String endpointCircuitBreakerTable) {
        return new EndpointCircuitBreakerStatements(
                cqlSession.prepare(
                        """
                        SELECT revision, state, opened_at, open_until, closed_at, probe_claims
                        FROM %s WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id
                        """.formatted(endpointCircuitBreakerTable)
                ),
                cqlSession.prepare(
                        """
                        INSERT INTO %s (
                            tenant_id, endpoint_id, revision, state, opened_at, open_until, closed_at, probe_claims
                        ) VALUES (
                            :tenant_id, :endpoint_id, :revision, :state, :opened_at, :open_until, :closed_at, :probe_claims
                        ) IF NOT EXISTS
                        """.formatted(endpointCircuitBreakerTable)
                ),
                cqlSession.prepare(
                        """
                        UPDATE %s SET revision = :revision, state = :state, opened_at = :opened_at, open_until = :open_until, closed_at = :closed_at, probe_claims = :probe_claims
                        WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id
                        IF revision = :expected_revision
                        """.formatted(endpointCircuitBreakerTable)
                )
        );
    }
}
