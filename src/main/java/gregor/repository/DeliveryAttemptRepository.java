package gregor.repository;

import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import gregor.entity.DeliveryAttempt;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.util.Assert;

import java.util.Objects;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class DeliveryAttemptRepository {

    private final ObjectProvider<CassandraStore> cassandraStores;
    private final CassandraTemplate cassandraTemplate;

    public void insertIfAbsent(DeliveryAttempt deliveryAttempt) {
        Assert.notNull(deliveryAttempt, "Entity must not be null");
        if (!isComplete(deliveryAttempt)) {
            throw new IllegalArgumentException("Invalid delivery attempt candidate");
        }
        try {
            CassandraStore cassandraStore = this.cassandraStores.getObject();
            BoundStatement boundStatement = cassandraStore
                    .insertAttempt()
                    .boundStatementBuilder()
                    .setUuid("tenant_id", deliveryAttempt.tenantId())
                    .setUuid("event_id", deliveryAttempt.eventId())
                    .setUuid("endpoint_id", deliveryAttempt.endpointId())
                    .setInt("replay_count", deliveryAttempt.replayCount())
                    .setInt("attempt_number", deliveryAttempt.attemptNumber())
                    .setUuid("attempt_id", deliveryAttempt.attemptId())
                    .setString("event_type", deliveryAttempt.eventType())
                    .setString("outcome", deliveryAttempt.outcome().name())
                    .set("http_status", deliveryAttempt.httpStatus(), Integer.class)
                    .setLong("latency_ms", deliveryAttempt.latencyMs())
                    .setInstant("attempted_at", deliveryAttempt.attemptedAt())
                    .setMap("details", deliveryAttempt.details(), String.class, String.class)
                    .setInt("retry_count", deliveryAttempt.retryCount())
                    .setInt("generation_start_attempt_count", deliveryAttempt.generationStartAttemptCount())
                    .setBoolean("dead_lettered", deliveryAttempt.deadLettered())
                    .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                    .setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL)
                    .setTracing(false)
                    .setIdempotence(false)
                    .build();
            UUID expectedAttemptId = expectedAttemptId(cassandraStore.execute(boundStatement), deliveryAttempt.attemptId());
            DeliveryAttempt storedAttempt = this.cassandraTemplate.selectOneById(deliveryAttempt.deliveryAttemptKey(), DeliveryAttempt.class);
            if (Objects.nonNull(storedAttempt) && isComplete(storedAttempt) && Objects.equals(expectedAttemptId, storedAttempt.attemptId())) {
                return;
            }
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }
        throw notConfirmed();
    }

    private static UUID expectedAttemptId(ResultSet resultSet, UUID candidateAttemptId) {
        ConditionalWriteResult conditionalWriteResult = ConditionalWriteResult.read(resultSet);
        return conditionalWriteResult.applied() ? candidateAttemptId : Objects.requireNonNull(conditionalWriteResult.firstRow().getUuid("attempt_id"));
    }

    private static boolean isComplete(DeliveryAttempt deliveryAttempt) {
        return Objects.nonNull(deliveryAttempt.deliveryAttemptKey())
                && Objects.nonNull(deliveryAttempt.eventId())
                && Objects.nonNull(deliveryAttempt.attemptId())
                && Objects.nonNull(deliveryAttempt.tenantId())
                && Objects.nonNull(deliveryAttempt.endpointId())
                && Objects.nonNull(deliveryAttempt.eventType())
                && Objects.nonNull(deliveryAttempt.outcome())
                && Objects.nonNull(deliveryAttempt.attemptedAt())
                && Objects.nonNull(deliveryAttempt.details());
    }

    private static IllegalStateException notConfirmed() {
        return new IllegalStateException("Delivery attempt persistence not confirmed");
    }
}
