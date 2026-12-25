package gregor.repository;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;

record EndpointLifecycleStatements(PreparedStatement selectLatest, PreparedStatement selectRevision, PreparedStatement insert) {

    static EndpointLifecycleStatements prepare(CqlSession cqlSession, String endpointLifecycleTransitionTable) {
        return new EndpointLifecycleStatements(cqlSession.prepare("""
                        SELECT revision, transition_id, from_state, to_state, actor, actor_type, reason, transitioned_at
                        FROM %s WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id LIMIT 1
                        """.formatted(endpointLifecycleTransitionTable)), cqlSession.prepare("""
                        SELECT revision, transition_id, from_state, to_state, actor, actor_type, reason, transitioned_at
                        FROM %s WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id AND revision = :revision
                        """.formatted(endpointLifecycleTransitionTable)), cqlSession.prepare("""
                        INSERT INTO %s (
                            tenant_id, endpoint_id, revision, transition_id, from_state, to_state, actor, actor_type, reason, transitioned_at
                        ) VALUES (
                            :tenant_id, :endpoint_id, :revision, :transition_id, :from_state, :to_state, :actor, :actor_type, :reason, :transitioned_at
                        ) IF NOT EXISTS
                        """.formatted(endpointLifecycleTransitionTable)));
    }
}
