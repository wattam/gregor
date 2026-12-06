package gregor.repository;

import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.dto.DeliveryKey;
import gregor.entity.DeadLetterOccurrenceKey;

import java.util.Objects;

final class DeadLetterOccurrenceRows {

    private DeadLetterOccurrenceRows() {
    }

    static BoundStatementBuilder bindKey(BoundStatementBuilder boundStatementBuilder, DeadLetterOccurrenceKey deadLetterOccurrenceKey) {
        return boundStatementBuilder
                .setInt("bucket", deadLetterOccurrenceKey.bucket())
                .setByte("row_kind", deadLetterOccurrenceKey.rowKind())
                .setUuid("row_id", deadLetterOccurrenceKey.rowId())
                .setUuid("key_tenant_id", deadLetterOccurrenceKey.keyTenantId())
                .setUuid("key_endpoint_id", deadLetterOccurrenceKey.keyEndpointId())
                .setInt("replay_count", deadLetterOccurrenceKey.replayCount());
    }

    static DeadLetterOccurrenceKey readKey(Row row) {
        if (row.isNull("row_kind")) {
            throw new IllegalArgumentException("Missing occurrence row kind");
        }
        return new DeadLetterOccurrenceKey(
                readInt(row, "bucket"),
                row.getByte("row_kind"),
                Objects.requireNonNull(row.getUuid("row_id")),
                Objects.requireNonNull(row.getUuid("key_tenant_id")),
                Objects.requireNonNull(row.getUuid("key_endpoint_id")),
                readInt(row, "replay_count")
        );
    }

    static DeliveryKey readTarget(Row row) {
        return new DeliveryKey(Objects.requireNonNull(row.getUuid("target_tenant_id")), Objects.requireNonNull(row.getUuid("target_event_id")), Objects.requireNonNull(row.getUuid("target_endpoint_id")));
    }

    static int readInt(Row row, String columnName) {
        if (row.isNull(columnName)) {
            throw new IllegalArgumentException("Missing occurrence row data");
        }
        return row.getInt(columnName);
    }
}
