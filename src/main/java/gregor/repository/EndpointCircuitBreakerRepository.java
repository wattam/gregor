package gregor.repository;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.type.ListType;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import gregor.component.Interrupts;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointProbeClaim;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Repository
@RequiredArgsConstructor
public class EndpointCircuitBreakerRepository {

    private final ObjectProvider<CassandraStore> cassandraStores;

    public Optional<EndpointCircuitBreaker> findByKey(EndpointHealthKey endpointHealthKey) {
        try {
            // A serial read observes any in-flight conditional write for the row.
            return this.read(endpointHealthKey, DefaultConsistencyLevel.LOCAL_SERIAL);
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
        }
    }

    public Optional<EndpointCircuitBreaker> findCurrentByKey(EndpointHealthKey endpointHealthKey) {
        try {
            return this.read(endpointHealthKey, DefaultConsistencyLevel.LOCAL_QUORUM);
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw new IllegalStateException("Endpoint circuit breaker read failed");
        }
    }

    public boolean insertIfAbsent(EndpointCircuitBreaker endpointCircuitBreaker) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            return write(cassandraStore, bindCircuitBreaker(cassandraStore.endpointCircuitBreakerStatements().insert(), endpointCircuitBreaker));
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            return false;
        }
    }

    public boolean replace(EndpointCircuitBreaker endpointCircuitBreaker, long expectedRevision) {
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            return write(cassandraStore, bindCircuitBreaker(cassandraStore.endpointCircuitBreakerStatements().replace(), endpointCircuitBreaker).setLong("expected_revision", expectedRevision));
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            return false;
        }
    }

    private Optional<EndpointCircuitBreaker> read(EndpointHealthKey endpointHealthKey, ConsistencyLevel consistencyLevel) {
        CassandraStore cassandraStore = this.cassandraStores.getObject();
        BoundStatement boundStatement = cassandraStore
                .endpointCircuitBreakerStatements()
                .select()
                .boundStatementBuilder()
                .setUuid("tenant_id", endpointHealthKey.tenantId())
                .setUuid("endpoint_id", endpointHealthKey.endpointId())
                .setConsistencyLevel(consistencyLevel)
                .setTracing(false)
                .setIdempotence(false)
                .build();
        Row row = cassandraStore.execute(boundStatement).one();
        return Objects.isNull(row) ? Optional.empty() : Optional.of(readCircuitBreaker(row, endpointHealthKey));
    }

    private static boolean write(CassandraStore cassandraStore, BoundStatementBuilder boundStatementBuilder) {
        BoundStatement boundStatement = ConditionalWriteSettings.build(boundStatementBuilder);
        return ConditionalWriteResult.read(cassandraStore.execute(boundStatement)).applied();
    }

    // Null timestamps are bound explicitly so that a replace clears them.
    private static BoundStatementBuilder bindCircuitBreaker(PreparedStatement preparedStatement, EndpointCircuitBreaker endpointCircuitBreaker) {
        ListType listType = (ListType) preparedStatement.getVariableDefinitions().get("probe_claims").getType();
        UserDefinedType userDefinedType = (UserDefinedType) listType.getElementType();
        List<UdtValue> udtValues = endpointCircuitBreaker.probeClaims().stream().map(endpointProbeClaim -> writeProbeClaim(userDefinedType, endpointProbeClaim)).toList();
        return preparedStatement
                .boundStatementBuilder()
                .setUuid("tenant_id", endpointCircuitBreaker.endpointHealthKey().tenantId())
                .setUuid("endpoint_id", endpointCircuitBreaker.endpointHealthKey().endpointId())
                .setLong("revision", endpointCircuitBreaker.revision())
                .setString("state", endpointCircuitBreaker.state().name())
                .setInstant("opened_at", endpointCircuitBreaker.openedAt())
                .setInstant("open_until", endpointCircuitBreaker.openUntil())
                .setInstant("closed_at", endpointCircuitBreaker.closedAt())
                .setList("probe_claims", udtValues, UdtValue.class);
    }

    private static UdtValue writeProbeClaim(UserDefinedType userDefinedType, EndpointProbeClaim endpointProbeClaim) {
        return userDefinedType
                .newValue()
                .setString("event_id", endpointProbeClaim.eventId())
                .setInt("replay_count", endpointProbeClaim.replayCount())
                .setInt("attempt_number", endpointProbeClaim.attemptNumber())
                .setUuid("claim_token", endpointProbeClaim.claimToken())
                .setInstant("expires_at", endpointProbeClaim.expiresAt());
    }

    private static EndpointCircuitBreaker readCircuitBreaker(Row row, EndpointHealthKey endpointHealthKey) {
        EndpointCircuitBreaker endpointCircuitBreaker = new EndpointCircuitBreaker(
                endpointHealthKey,
                Objects.requireNonNull(row.get("revision", Long.class)),
                CircuitBreakerState.valueOf(Objects.requireNonNull(row.getString("state"))),
                row.getInstant("opened_at"),
                row.getInstant("open_until"),
                row.getInstant("closed_at"),
                Objects.requireNonNull(row.getList("probe_claims", UdtValue.class)).stream().map(EndpointCircuitBreakerRepository::readProbeClaim).toList()
        );
        if (endpointCircuitBreaker.revision() < 1L || !hasRequiredTimestamps(endpointCircuitBreaker) || !hasValidProbeClaims(endpointCircuitBreaker.probeClaims())) {
            throw new IllegalArgumentException("Endpoint circuit breaker record is invalid");
        }
        return endpointCircuitBreaker;
    }

    private static EndpointProbeClaim readProbeClaim(UdtValue udtValue) {
        return new EndpointProbeClaim(
                Objects.requireNonNull(udtValue.getString("event_id")),
                Objects.requireNonNull(udtValue.get("replay_count", Integer.class)),
                Objects.requireNonNull(udtValue.get("attempt_number", Integer.class)),
                Objects.requireNonNull(udtValue.getUuid("claim_token")),
                Objects.requireNonNull(udtValue.getInstant("expires_at"))
        );
    }

    private static boolean hasValidProbeClaims(List<EndpointProbeClaim> endpointProbeClaims) {
        return endpointProbeClaims
                .stream()
                .allMatch(
                        endpointProbeClaim -> endpointProbeClaim.replayCount() >= 0
                                && endpointProbeClaim.attemptNumber() >= 1
                                && endpointProbeClaims.stream().filter(otherEndpointProbeClaim -> isSameClaim(endpointProbeClaim, otherEndpointProbeClaim)).count() == 1L
                );
    }

    private static boolean isSameClaim(EndpointProbeClaim firstEndpointProbeClaim, EndpointProbeClaim secondEndpointProbeClaim) {
        return Objects.equals(firstEndpointProbeClaim.claimToken(), secondEndpointProbeClaim.claimToken()) || firstEndpointProbeClaim.hasSameLogicalAttempt(secondEndpointProbeClaim);
    }

    private static boolean hasRequiredTimestamps(EndpointCircuitBreaker endpointCircuitBreaker) {
        return switch (endpointCircuitBreaker.state()) {
            case OPEN -> Objects.nonNull(endpointCircuitBreaker.openedAt()) && Objects.nonNull(endpointCircuitBreaker.openUntil()) && endpointCircuitBreaker.openUntil().isAfter(endpointCircuitBreaker.openedAt());
            case CLOSED -> Objects.nonNull(endpointCircuitBreaker.closedAt());
            case HALF_OPEN -> false;
        };
    }
}
