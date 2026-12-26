package gregor.integration;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.config.properties.CassandraStoreProperties;
import gregor.dto.DeliveryKey;
import gregor.entity.EndpointHealthKey;
import gregor.repository.CassandraStore;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.Strings;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@RequiredArgsConstructor
final class CassandraTestRows {

    static final String AUDIT_RESULT_COLUMNS = "attempt_number, retry_count, replay_count, outcome, http_status, dead_lettered";
    static final UUID TENANT_ID = UUID.fromString(WebhookEnvelopeFixtures.TENANT_ID);
    static final UUID ENDPOINT_ID = UUID.fromString(WebhookEnvelopeFixtures.ENDPOINT_ID);
    static final UUID ZERO_ID = new UUID(0L, 0L);
    static final String FIXTURE_OCCURRENCE_KEYS = " AND key_tenant_id = " + TENANT_ID + " AND key_endpoint_id = " + ENDPOINT_ID;
    static final String LOCATOR_KEYS = " AND key_tenant_id = " + ZERO_ID + " AND key_endpoint_id = " + ZERO_ID;
    static final String FIXTURE_ATTEMPT_KEYS = " AND tenant_id = " + TENANT_ID + " AND endpoint_id = " + ENDPOINT_ID;

    private final CqlSession cqlSession;
    private final CassandraStoreProperties cassandraStoreProperties;
    private final ObjectProvider<CassandraStore> cassandraStores;

    static DeliveryKey deliveryKey(UUID eventId) {
        return deliveryKey(eventId, ENDPOINT_ID);
    }

    static DeliveryKey deliveryKey(UUID eventId, UUID endpointId) {
        return new DeliveryKey(TENANT_ID, eventId, endpointId);
    }

    List<Map<String, Object>> attempts(String eventId, String columns) {
        return this.attempts(deliveryKey(UUID.fromString(eventId)), columns);
    }

    List<Map<String, Object>> attempts(DeliveryKey deliveryKey, String columns) {
        String cql = "SELECT " + columns + " FROM " + this.table("delivery_attempt") + " WHERE tenant_id = ? AND event_id = ? AND endpoint_id = ?";
        return this.query(cql, deliveryKey.tenantId(), deliveryKey.eventId(), deliveryKey.endpointId()).stream().map(CassandraTestRows::columns).toList();
    }

    List<Map<String, Object>> awaitAttempts(DeliveryKey deliveryKey, int expectedCount, String columns) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            List<Map<String, Object>> attemptRows = this.attempts(deliveryKey, columns);
            if (attemptRows.size() == expectedCount) {
                return attemptRows;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Expected " + expectedCount + " attempt rows for event " + deliveryKey.eventId());
    }

    int attemptCount(String eventId) {
        return this.attemptCount(deliveryKey(UUID.fromString(eventId)));
    }

    int attemptCount(DeliveryKey deliveryKey) {
        return this.attempts(deliveryKey, "attempt_number").size();
    }

    List<Row> canonicalRows(UUID eventId) {
        return this.canonicalRows(deliveryKey(eventId));
    }

    List<Row> canonicalRows(DeliveryKey deliveryKey) {
        return this.query("SELECT replay_count, occurrence_id, writer_schema_id, datum_bytes, dead_lettered_at, expires_epoch_second, expires_nano, delivery_attempt_count, replay_datum_size, replay_counters_valid, " + "TTL(writer_schema_id) AS ttl, WRITETIME(writer_schema_id) AS written_at FROM " + this.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND key_tenant_id = ? AND key_endpoint_id = ?", DeadLetterOccurrenceIds.bucketForEvent(deliveryKey.eventId()), deliveryKey.eventId(), deliveryKey.tenantId(), deliveryKey.endpointId());
    }

    List<Row> locatorRows(UUID occurrenceId) {
        return this.query("SELECT target_event_id, target_tenant_id, target_endpoint_id, target_replay_count, TTL(target_replay_count) AS ttl, WRITETIME(target_replay_count) AS written_at FROM " + this.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 1 AND row_id = ? AND key_tenant_id = ? AND key_endpoint_id = ? AND replay_count = -1", DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId), occurrenceId, ZERO_ID, ZERO_ID);
    }

    List<Row> locatorRowsForEvent(UUID eventId) {
        return this.query("SELECT target_event_id FROM " + this.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 1", DeadLetterOccurrenceIds.bucketForEvent(eventId)).stream().filter(row -> Objects.equals(row.getUuid("target_event_id"), eventId)).toList();
    }

    void insertLocator(UUID occurrenceId, UUID targetEventId, Integer targetReplayCount, int ttl) {
        this.query("INSERT INTO " + this.table("dead_letter_occurrence") + " (bucket, row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count, target_tenant_id, target_event_id, target_endpoint_id, target_replay_count)" + " VALUES (?, 1, ?, ?, ?, -1, ?, ?, ?, ?) USING TTL ?", DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId), occurrenceId, ZERO_ID, ZERO_ID, TENANT_ID, targetEventId, ENDPOINT_ID, targetReplayCount, ttl);
    }

    Map<String, Object> healthRow(EndpointHealthKey endpointHealthKey) {
        return this.healthRows(endpointHealthKey).getFirst();
    }

    List<Map<String, Object>> healthRows(EndpointHealthKey endpointHealthKey) {
        String cql = "SELECT revision, state, transitioned_at, newest_attempted_at, failing_since, consecutive_failures, consecutive_successes, signals, TTL(revision) AS ttl, WRITETIME(revision) AS written_at FROM " + this.table("endpoint_health") + " WHERE tenant_id = ? AND endpoint_id = ?";
        return this.query(cql, endpointHealthKey.tenantId(), endpointHealthKey.endpointId()).stream().map(CassandraTestRows::columns).toList();
    }

    void mutateHealth(EndpointHealthKey endpointHealthKey, String assignment) {
        this.mutate("endpoint_health", endpointHealthKey, assignment);
    }

    Map<String, Object> circuitBreakerRow(EndpointHealthKey endpointHealthKey) {
        return this.circuitBreakerRows(endpointHealthKey).getFirst();
    }

    List<Map<String, Object>> circuitBreakerRows(EndpointHealthKey endpointHealthKey) {
        String cql = "SELECT revision, state, opened_at, open_until, closed_at, probe_claims, TTL(revision) AS ttl, WRITETIME(revision) AS written_at FROM " + this.table("endpoint_circuit_breaker") + " WHERE tenant_id = ? AND endpoint_id = ?";
        return this.query(cql, endpointHealthKey.tenantId(), endpointHealthKey.endpointId()).stream().map(CassandraTestRows::columns).toList();
    }

    void mutateCircuitBreaker(EndpointHealthKey endpointHealthKey, String assignment) {
        this.mutate("endpoint_circuit_breaker", endpointHealthKey, assignment);
    }

    // Returns the audit entries in revision order.
    List<Map<String, Object>> lifecycleRows(EndpointHealthKey endpointHealthKey) {
        String cql = "SELECT revision, transition_id, from_state, to_state, actor, actor_type, reason, transitioned_at, TTL(transition_id) AS ttl, WRITETIME(transition_id) AS written_at FROM " + this.table("endpoint_lifecycle_transition") + " WHERE tenant_id = ? AND endpoint_id = ? ORDER BY revision ASC";
        return this.query(cql, endpointHealthKey.tenantId(), endpointHealthKey.endpointId()).stream().map(CassandraTestRows::columns).toList();
    }

    void mutateLifecycle(EndpointHealthKey endpointHealthKey, long revision, String assignment) {
        Row row = this.query("UPDATE " + this.table("endpoint_lifecycle_transition") + " SET " + assignment + " WHERE tenant_id = ? AND endpoint_id = ? AND revision = ? IF EXISTS", endpointHealthKey.tenantId(), endpointHealthKey.endpointId(), revision).getFirst();
        requireApplied(row, "endpoint_lifecycle_transition", assignment);
    }

    private void mutate(String tableName, EndpointHealthKey endpointHealthKey, String assignment) {
        // A conditional update is ordered after the conditional write that it corrupts.
        Row row = this.query("UPDATE " + this.table(tableName) + " SET " + assignment + " WHERE tenant_id = ? AND endpoint_id = ? IF EXISTS", endpointHealthKey.tenantId(), endpointHealthKey.endpointId()).getFirst();
        requireApplied(row, tableName, assignment);
    }

    private static void requireApplied(Row row, String tableName, String assignment) {
        if (!row.getBoolean("[applied]")) {
            throw new AssertionError("Fixture row was not changed in " + tableName + ": " + assignment);
        }
    }

    List<Row> query(String cql, Object... values) {
        this.cassandraStores.getObject();
        return this.cqlSession.execute(SimpleStatement.newInstance(cql, values).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)).all();
    }

    String table(String tableName) {
        return CqlIdentifier.fromInternal(this.cassandraStoreProperties.keyspace()).asCql(true) + "." + tableName;
    }

    static String cql(Statement<?> statement) {
        return switch (statement) {
            case BoundStatement boundStatement -> boundStatement.getPreparedStatement().getQuery().stripLeading();
            case SimpleStatement simpleStatement -> simpleStatement.getQuery().stripLeading();
            case null, default -> "";
        };
    }

    static boolean isSelect(Statement<?> statement) {
        return Strings.CI.startsWith(cql(statement), "SELECT");
    }

    static boolean isHealthSelect(Statement<?> statement) {
        return isSelect(statement) && Strings.CS.contains(cql(statement), ".endpoint_health");
    }

    static boolean isHealthWrite(Statement<?> statement) {
        return isWrite(statement) && Strings.CS.contains(cql(statement), ".endpoint_health");
    }

    static boolean isCircuitBreakerSelect(Statement<?> statement) {
        return isSelect(statement) && Strings.CS.contains(cql(statement), ".endpoint_circuit_breaker");
    }

    static boolean isCircuitBreakerWrite(Statement<?> statement) {
        return isWrite(statement) && Strings.CS.contains(cql(statement), ".endpoint_circuit_breaker");
    }

    static boolean isLifecycleSelect(Statement<?> statement) {
        return isSelect(statement) && Strings.CS.contains(cql(statement), ".endpoint_lifecycle_transition");
    }

    static boolean isLifecycleWrite(Statement<?> statement) {
        return isWrite(statement) && Strings.CS.contains(cql(statement), ".endpoint_lifecycle_transition");
    }

    private static boolean isWrite(Statement<?> statement) {
        return Strings.CI.startsWithAny(cql(statement), "INSERT", "UPDATE");
    }

    static List<Statement<?>> observedStatements(CqlSession cqlSession) {
        return Mockito.mockingDetails(cqlSession).getInvocations().stream().filter(invocation -> Objects.equals(invocation.getMethod().getName(), "execute") && invocation.getArguments().length == 2 && invocation.getArgument(0) instanceof Statement<?>).<Statement<?>>map(invocation -> invocation.getArgument(0)).toList();
    }

    private static Map<String, Object> columns(Row row) {
        Map<String, Object> columns = new LinkedHashMap<>();
        row.getColumnDefinitions().forEach(columnDefinition -> {
            CqlIdentifier name = columnDefinition.getName();
            columns.put(name.asInternal(), row.getObject(name));
        });
        return columns;
    }
}
