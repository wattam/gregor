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
import gregor.dto.EndpointHealthCursor;
import gregor.dto.EndpointHealthQuery;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import gregor.entity.StoredEndpointHealth;
import gregor.repository.EndpointHealthStatements.ListFilter;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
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

    public Optional<StoredEndpointHealth> findStoredByKey(EndpointHealthKey endpointHealthKey) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            BoundStatementBuilder boundStatementBuilder = cassandraStore
                    .endpointHealthStatements()
                    .selectStored()
                    .boundStatementBuilder()
                    .setUuid("tenant_id", endpointHealthKey.tenantId())
                    .setUuid("endpoint_id", endpointHealthKey.endpointId());
            Row row = cassandraStore.execute(buildStoredRead(boundStatementBuilder)).one();
            return Objects.isNull(row) ? Optional.empty() : Optional.of(readStored(row));
        } catch (RuntimeException exception) {
            throw readFailure(exception);
        }
    }

    public List<StoredEndpointHealth> findStored(EndpointHealthQuery endpointHealthQuery, int maximumRecords) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            // The extra row leaves room for the cursor row.
            BoundStatementBuilder boundStatementBuilder = bindQuery(cassandraStore.endpointHealthStatements(), endpointHealthQuery).setPageSize(maximumRecords + 1);
            EndpointHealthCursor endpointHealthCursor = endpointHealthQuery.endpointHealthCursor();
            List<StoredEndpointHealth> storedEndpointHealths = new ArrayList<>();
            for (Row row : cassandraStore.execute(buildStoredRead(boundStatementBuilder))) {
                StoredEndpointHealth storedEndpointHealth = readStored(row);
                if (Objects.nonNull(endpointHealthCursor) && endpointHealthCursor.covers(storedEndpointHealth.token(), storedEndpointHealth.endpointHealthKey())) {
                    continue;
                }
                storedEndpointHealths.add(storedEndpointHealth);
                // Advancing the iterator again could fetch another driver page.
                if (storedEndpointHealths.size() == maximumRecords) {
                    break;
                }
            }
            return storedEndpointHealths;
        } catch (RuntimeException exception) {
            throw readFailure(exception);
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

    private static BoundStatementBuilder bindQuery(EndpointHealthStatements endpointHealthStatements, EndpointHealthQuery endpointHealthQuery) {
        BoundStatementBuilder boundStatementBuilder = endpointHealthStatements.selectList().get(ListFilter.of(endpointHealthQuery)).boundStatementBuilder();
        if (Objects.nonNull(endpointHealthQuery.tenantId())) {
            boundStatementBuilder = boundStatementBuilder.setUuid("tenant_id", endpointHealthQuery.tenantId());
        }
        if (Objects.nonNull(endpointHealthQuery.state())) {
            boundStatementBuilder = boundStatementBuilder.setString("state", endpointHealthQuery.state().name());
        }
        if (Objects.nonNull(endpointHealthQuery.endpointHealthCursor())) {
            boundStatementBuilder = boundStatementBuilder.setLong("partition_token", endpointHealthQuery.endpointHealthCursor().token());
        }
        return boundStatementBuilder;
    }

    private static BoundStatement buildStoredRead(BoundStatementBuilder boundStatementBuilder) {
        return boundStatementBuilder.setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM).setTracing(false).setIdempotence(false).build();
    }

    private static IllegalStateException readFailure(RuntimeException exception) {
        Interrupts.restoreIfNeeded(exception);
        return new IllegalStateException("Endpoint health read failed");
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

    private static StoredEndpointHealth readStored(Row row) {
        EndpointHealthKey endpointHealthKey = new EndpointHealthKey(row.getUuid("tenant_id"), row.getUuid("endpoint_id"));
        long token = row.getLong("partition_token");
        EndpointHealth endpointHealth;
        try {
            endpointHealth = readHealth(row, endpointHealthKey);
        } catch (RuntimeException exception) {
            endpointHealth = null;
        }
        return new StoredEndpointHealth(endpointHealthKey, token, endpointHealth);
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
