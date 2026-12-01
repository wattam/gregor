package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.entity.DeliveryAttempt;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Repository;

import java.util.Objects;

@Repository
@RequiredArgsConstructor
public class DeliveryAttemptRepository {

    private final ObjectProvider<CassandraStore> cassandraStores;

    public void insertIfAbsent(DeliveryAttempt deliveryAttempt) {
        CassandraStore cassandraStore = this.cassandraStores.getObject();
        try {
            BoundStatement boundStatement = cassandraStore
                    .insertAttempt()
                    .boundStatementBuilder()
                    .setUuid("event_id", deliveryAttempt.eventId())
                    .setInt("attempt_number", deliveryAttempt.attemptNumber())
                    .setUuid("attempt_id", deliveryAttempt.attemptId())
                    .setUuid("tenant_id", deliveryAttempt.tenantId())
                    .setUuid("endpoint_id", deliveryAttempt.endpointId())
                    .setString("event_type", deliveryAttempt.eventType())
                    .setString("outcome", deliveryAttempt.outcome().name())
                    .set("http_status", deliveryAttempt.httpStatus(), Integer.class)
                    .setLong("latency_ms", deliveryAttempt.latencyMs())
                    .setInstant("attempted_at", deliveryAttempt.attemptedAt())
                    .setMap("details", deliveryAttempt.details(), String.class, String.class)
                    .setInt("retry_count", deliveryAttempt.retryCount())
                    .setInt("replay_count", deliveryAttempt.replayCount())
                    .setBoolean("dead_lettered", deliveryAttempt.deadLettered())
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                    .setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL)
                    .setTracing(false)
                    .setIdempotence(false)
                    .build();

            Row row = cassandraStore.execute(boundStatement).one();
            if (Objects.nonNull(row) && !row.isNull("[applied]") && (row.getBoolean("[applied]") || Objects.nonNull(row.getUuid("attempt_id")))) {
                return;
            }
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }
        throw notConfirmed();
    }

    private static IllegalStateException notConfirmed() {
        return new IllegalStateException("Delivery attempt persistence not confirmed");
    }
}
