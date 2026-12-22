package gregor.repository;

import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataTypes;
import gregor.entity.DeliveryAttempt;
import lombok.RequiredArgsConstructor;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.data.cassandra.core.EntityWriteResult;
import org.springframework.data.cassandra.core.WriteResult;
import org.springframework.stereotype.Repository;
import org.springframework.util.Assert;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class DeliveryAttemptRepository {

    private final CassandraTemplate cassandraTemplate;

    public DeliveryAttempt insertIfAbsent(DeliveryAttempt deliveryAttempt) {
        Assert.notNull(deliveryAttempt, "Entity must not be null");
        if (!isComplete(deliveryAttempt)) {
            throw new IllegalArgumentException("Invalid delivery attempt candidate");
        }
        try {
            EntityWriteResult<DeliveryAttempt> entityWriteResult = this.cassandraTemplate.insert(deliveryAttempt, ConditionalWriteSettings.IF_NOT_EXISTS_INSERT_OPTIONS);
            UUID expectedAttemptId = expectedAttemptId(entityWriteResult, deliveryAttempt.attemptId());
            DeliveryAttempt storedAttempt = this.cassandraTemplate.selectOneById(deliveryAttempt.deliveryAttemptKey(), DeliveryAttempt.class);
            if (Objects.nonNull(storedAttempt) && isComplete(storedAttempt) && Objects.equals(expectedAttemptId, storedAttempt.attemptId())) {
                return storedAttempt;
            }
        } catch (RuntimeException exception) {
            throw notConfirmed();
        }
        throw notConfirmed();
    }

    private static UUID expectedAttemptId(WriteResult writeResult, UUID candidateAttemptId) {
        List<Row> rows = writeResult.getRows();
        Row firstRow = rows.isEmpty() ? null : rows.getFirst();
        if (Objects.isNull(firstRow)) {
            throw notConfirmed();
        }
        ColumnDefinitions columnDefinitions = firstRow.getColumnDefinitions();
        int appliedIndex = columnDefinitions.firstIndexOf("[applied]");
        if (appliedIndex < 0 || !Objects.equals(columnDefinitions.get(appliedIndex).getType(), DataTypes.BOOLEAN) || firstRow.isNull(appliedIndex)) {
            throw notConfirmed();
        }
        return firstRow.getBoolean(appliedIndex) ? candidateAttemptId : Objects.requireNonNull(firstRow.getUuid("attempt_id"));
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
