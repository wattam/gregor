package gregor.repository;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.component.Interrupts;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

@Repository
@RequiredArgsConstructor
public class EndpointLifecycleRepository {

    private final ObjectProvider<CassandraStore> cassandraStores;

    public Optional<EndpointLifecycleTransition> findLatest(EndpointHealthKey endpointHealthKey) {
        // A serial read observes any in-flight conditional write for the endpoint.
        return this.find(endpointHealthKey, DefaultConsistencyLevel.LOCAL_SERIAL, endpointLifecycleStatements -> endpointLifecycleStatements.selectLatest().boundStatementBuilder());
    }

    // Confirmed transitions commit at LOCAL_QUORUM, so this read observes them without a Paxos round.
    public Optional<EndpointLifecycleTransition> findCurrent(EndpointHealthKey endpointHealthKey) {
        return this.find(endpointHealthKey, DefaultConsistencyLevel.LOCAL_QUORUM, endpointLifecycleStatements -> endpointLifecycleStatements.selectLatest().boundStatementBuilder());
    }

    public Optional<EndpointLifecycleTransition> findByRevision(EndpointHealthKey endpointHealthKey, long revision) {
        return this.find(endpointHealthKey, DefaultConsistencyLevel.LOCAL_SERIAL, endpointLifecycleStatements -> endpointLifecycleStatements.selectRevision().boundStatementBuilder().setLong("revision", revision));
    }

    // A false result means that the write was rejected or that its result is unknown.
    public boolean insertIfAbsent(EndpointLifecycleTransition endpointLifecycleTransition) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            BoundStatement boundStatement = ConditionalWriteSettings.build(bindTransition(cassandraStore.endpointLifecycleStatements().insert().boundStatementBuilder(), endpointLifecycleTransition));
            return ConditionalWriteResult.read(cassandraStore.execute(boundStatement)).applied();
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            return false;
        }
    }

    private Optional<EndpointLifecycleTransition> find(EndpointHealthKey endpointHealthKey, ConsistencyLevel consistencyLevel, Function<EndpointLifecycleStatements, BoundStatementBuilder> selectFunction) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            BoundStatement boundStatement = selectFunction.apply(cassandraStore.endpointLifecycleStatements()).setUuid("tenant_id", endpointHealthKey.tenantId()).setUuid("endpoint_id", endpointHealthKey.endpointId()).setConsistencyLevel(consistencyLevel).setTracing(false).setIdempotence(false).build();
            Row row = cassandraStore.execute(boundStatement).one();
            return Objects.isNull(row) ? Optional.empty() : Optional.of(readTransition(row, endpointHealthKey));
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw new IllegalStateException("Endpoint lifecycle read failed");
        }
    }

    private static BoundStatementBuilder bindTransition(BoundStatementBuilder boundStatementBuilder, EndpointLifecycleTransition endpointLifecycleTransition) {
        return boundStatementBuilder.setUuid("tenant_id", endpointLifecycleTransition.endpointHealthKey().tenantId()).setUuid("endpoint_id", endpointLifecycleTransition.endpointHealthKey().endpointId()).setLong("revision", endpointLifecycleTransition.revision()).setUuid("transition_id", endpointLifecycleTransition.transitionId()).setString("from_state", endpointLifecycleTransition.fromState().name()).setString("to_state", endpointLifecycleTransition.toState().name()).setString("actor", endpointLifecycleTransition.actor()).setString("actor_type", endpointLifecycleTransition.actorType().name()).setString("reason", endpointLifecycleTransition.reason()).setInstant("transitioned_at", endpointLifecycleTransition.transitionedAt());
    }

    private static EndpointLifecycleTransition readTransition(Row row, EndpointHealthKey endpointHealthKey) {
        EndpointLifecycleTransition endpointLifecycleTransition = new EndpointLifecycleTransition(endpointHealthKey, Objects.requireNonNull(row.get("revision", Long.class)), Objects.requireNonNull(row.getUuid("transition_id")), EndpointLifecycleState.valueOf(Objects.requireNonNull(row.getString("from_state"))), EndpointLifecycleState.valueOf(Objects.requireNonNull(row.getString("to_state"))), Objects.requireNonNull(row.getString("actor")), EndpointLifecycleActorType.valueOf(Objects.requireNonNull(row.getString("actor_type"))), Objects.requireNonNull(row.getString("reason")), Objects.requireNonNull(row.getInstant("transitioned_at")));
        if (endpointLifecycleTransition.revision() < 1L) {
            throw new IllegalArgumentException("Endpoint lifecycle record is invalid");
        }
        return endpointLifecycleTransition;
    }
}
