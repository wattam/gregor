package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.type.ListType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import gregor.component.Interrupts;
import gregor.dto.DeliveryOutcome;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Repository
@RequiredArgsConstructor
public class EndpointHealthRepository {

    private final ObjectProvider<CassandraStore> cassandraStores;

    public Optional<EndpointHealth> findByKey(EndpointHealthKey endpointHealthKey) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            // A serial read observes any in-flight conditional write for the record.
            BoundStatement boundStatement = cassandraStore
                    .endpointHealthStatements()
                    .select()
                    .boundStatementBuilder()
                    .setUuid("tenant_id", endpointHealthKey.tenantId())
                    .setUuid("endpoint_id", endpointHealthKey.endpointId())
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL)
                    .setTracing(false)
                    .setIdempotence(false)
                    .build();
            Row row = cassandraStore.execute(boundStatement).one();
            return Objects.isNull(row) ? Optional.empty() : Optional.of(readHealth(row, endpointHealthKey));
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw new IllegalStateException("Endpoint health persistence not confirmed");
        }
    }

    public boolean insertIfAbsent(EndpointHealth endpointHealth) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            return write(cassandraStore, bindHealth(cassandraStore.endpointHealthStatements().insert(), endpointHealth));
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            return false;
        }
    }

    public boolean replace(EndpointHealth endpointHealth, long expectedRevision) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            return write(cassandraStore, bindHealth(cassandraStore.endpointHealthStatements().replace(), endpointHealth).setLong("expected_revision", expectedRevision));
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            return false;
        }
    }

    private static boolean write(CassandraStore cassandraStore, BoundStatementBuilder boundStatementBuilder) {
        BoundStatement boundStatement = ConditionalWriteSettings.build(boundStatementBuilder);
        return ConditionalWriteResult.read(cassandraStore.execute(boundStatement)).applied();
    }

    private static BoundStatementBuilder bindHealth(PreparedStatement preparedStatement, EndpointHealth endpointHealth) {
        ListType listType = (ListType) preparedStatement.getVariableDefinitions().get("signals").getType();
        UserDefinedType userDefinedType = (UserDefinedType) listType.getElementType();
        List<UdtValue> udtValues = endpointHealth.signals().stream().map(endpointHealthSignal -> writeSignal(userDefinedType, endpointHealthSignal)).toList();
        return preparedStatement
                .boundStatementBuilder()
                .setUuid("tenant_id", endpointHealth.endpointHealthKey().tenantId())
                .setUuid("endpoint_id", endpointHealth.endpointHealthKey().endpointId())
                .setLong("revision", endpointHealth.revision())
                .setString("state", endpointHealth.state().name())
                .setInstant("transitioned_at", endpointHealth.transitionedAt())
                .setInstant("newest_attempted_at", endpointHealth.newestAttemptedAt())
                .setInt("consecutive_failures", endpointHealth.consecutiveFailures())
                .setInt("consecutive_successes", endpointHealth.consecutiveSuccesses())
                .setList("signals", udtValues, UdtValue.class);
    }

    private static UdtValue writeSignal(UserDefinedType userDefinedType, EndpointHealthSignal endpointHealthSignal) {
        return userDefinedType
                .newValue()
                .setUuid("event_id", endpointHealthSignal.eventId())
                .setInt("replay_count", endpointHealthSignal.replayCount())
                .setInt("attempt_number", endpointHealthSignal.attemptNumber())
                .setInstant("attempted_at", endpointHealthSignal.attemptedAt())
                .setString("outcome", endpointHealthSignal.outcome().name())
                .set("http_status", endpointHealthSignal.httpStatus(), Integer.class)
                .setString("failure_type", endpointHealthSignal.failureType());
    }

    private static EndpointHealth readHealth(Row row, EndpointHealthKey endpointHealthKey) {
        long revision = Objects.requireNonNull(row.get("revision", Long.class));
        List<UdtValue> udtValues = Objects.requireNonNull(row.getList("signals", UdtValue.class));
        if (revision < 1L || udtValues.isEmpty()) {
            throw new IllegalArgumentException("Endpoint health record is invalid");
        }
        return new EndpointHealth(
                endpointHealthKey,
                revision,
                EndpointHealthState.valueOf(Objects.requireNonNull(row.getString("state"))),
                Objects.requireNonNull(row.getInstant("transitioned_at")),
                Objects.requireNonNull(row.getInstant("newest_attempted_at")),
                Objects.requireNonNull(row.get("consecutive_failures", Integer.class)),
                Objects.requireNonNull(row.get("consecutive_successes", Integer.class)),
                udtValues.stream().map(EndpointHealthRepository::readSignal).toList()
        );
    }

    private static EndpointHealthSignal readSignal(UdtValue udtValue) {
        return new EndpointHealthSignal(
                Objects.requireNonNull(udtValue.getUuid("event_id")),
                Objects.requireNonNull(udtValue.get("replay_count", Integer.class)),
                Objects.requireNonNull(udtValue.get("attempt_number", Integer.class)),
                Objects.requireNonNull(udtValue.getInstant("attempted_at")),
                DeliveryOutcome.valueOf(Objects.requireNonNull(udtValue.getString("outcome"))),
                udtValue.get("http_status", Integer.class),
                udtValue.getString("failure_type")
        );
    }
}
