package gregor.integration;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.DefaultBatchType;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import com.datastax.oss.driver.api.core.type.DataTypes;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.dto.DeliveryOutcome;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeadLetterOccurrenceKey;
import gregor.entity.DeliveryAttempt;
import gregor.entity.DeliveryAttemptKey;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.DeliveryAttemptRepository;
import org.apache.commons.lang3.Strings;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.data.cassandra.core.CassandraTemplate;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

class CassandraRepositoryIntegrationTests {

    private static final UUID TENANT_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID ENDPOINT_ID = UUID.fromString("00000000-0000-0000-0000-000000000002");
    private static final Instant NOW = Instant.parse("2026-01-01T12:00:00Z");
    private static final Instant STORED_TIME = Instant.parse("2026-01-01T12:00:00.123Z");
    private static final Instant CANDIDATE_TIME = Instant.parse("2026-01-01T12:00:00.123456789Z");
    private static final Instant DEADLINE = Instant.parse("2026-01-01T12:10:00.000000001Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final List<String> CANONICAL_COLUMNS = List.of(
            "occurrence_id",
            "writer_schema_id",
            "datum_bytes",
            "delivery_attempt_count",
            "replay_datum_size",
            "replay_counters_valid",
            "dead_lettered_at",
            "expires_epoch_second",
            "expires_nano"
    );
    private static final List<String> ATTEMPT_COLUMNS = List.of(
            "tenant_id",
            "event_id",
            "endpoint_id",
            "replay_count",
            "attempt_number",
            "attempt_id",
            "event_type",
            "outcome",
            "http_status",
            "latency_ms",
            "attempted_at",
            "details",
            "retry_count",
            "generation_start_attempt_count",
            "dead_lettered"
    );
    private static final List<String> LOCATOR_COLUMNS = List.of("target_tenant_id", "target_event_id", "target_endpoint_id", "target_replay_count");

    @Test
    void createsTheCurrentSchemaOnFirstReadAndMapsRowsWrittenInThatSchema() {
        String keyspace = "it_cassandra_" + UUID.randomUUID().toString().replace("-", "");
        UUID eventId = UUID.randomUUID();
        UUID attemptId = UUID.randomUUID();
        UUID occurrenceId = new DeadLetterOccurrenceIds().create(eventId);
        try (CqlSession cqlSession = LiveTestApplication.directSession()) {
            try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean, "--gregor.cassandra.keyspace=" + keyspace)) {
                CassandraTemplate cassandraTemplate = applicationContext.getBean(CassandraTemplate.class);
                DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
                Assertions.assertThat(tablesIn(cqlSession, keyspace)).isEmpty();

                Assertions.assertThat(deadLetterOccurrenceRepository.findById(occurrenceId)).isEmpty();

                Assertions.assertThat(applicationContext.getBean(CqlSession.class).getKeyspace()).isEmpty();
                Assertions.assertThat(tablesIn(cqlSession, keyspace)).containsExactlyInAnyOrder("delivery_attempt", "dead_letter_occurrence", "endpoint_health", "endpoint_circuit_breaker");
                CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
                Row keyspaceRow = cassandraTestRows.query("SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?", keyspace).getFirst();
                Assertions.assertThat(keyspaceRow.getBoolean("durable_writes")).isTrue();
                Map<String, String> replication = keyspaceRow.getMap("replication", String.class, String.class);
                Assertions.assertThat(replication).containsOnlyKeys("class", "datacenter1").containsEntry("datacenter1", "1");
                Assertions.assertThat(replication.get("class")).endsWith(".NetworkTopologyStrategy");
                assertKeys(
                        cassandraTestRows,
                        keyspace,
                        "delivery_attempt",
                        "tenant_id:partition_key:0:none",
                        "event_id:partition_key:1:none",
                        "endpoint_id:partition_key:2:none",
                        "replay_count:clustering:0:asc",
                        "attempt_number:clustering:1:asc"
                );
                assertKeys(
                        cassandraTestRows,
                        keyspace,
                        "dead_letter_occurrence",
                        "bucket:partition_key:0:none",
                        "row_kind:clustering:0:asc",
                        "row_id:clustering:1:asc",
                        "key_tenant_id:clustering:2:asc",
                        "key_endpoint_id:clustering:3:asc",
                        "replay_count:clustering:4:desc"
                );
                assertKeys(cassandraTestRows, keyspace, "endpoint_health", "tenant_id:partition_key:0:none", "endpoint_id:partition_key:1:none");
                Assertions.assertThat(cassandraTestRows.query("SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = 'endpoint_health'", keyspace))
                        .extracting(row -> row.getString("column_name"))
                        .containsExactlyInAnyOrder("tenant_id", "endpoint_id", "revision", "state", "transitioned_at", "newest_attempted_at", "consecutive_failures", "consecutive_successes", "signals");
                Assertions.assertThat(cassandraTestRows.query("SELECT index_name, options FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = 'endpoint_health'", keyspace))
                        .extracting(row -> row.getString("index_name"), row -> row.getMap("options", String.class, String.class))
                        .containsExactlyInAnyOrder(
                                Assertions.tuple("endpoint_health_tenant_id_idx", Map.of("class_name", "StorageAttachedIndex", "target", "tenant_id")),
                                Assertions.tuple("endpoint_health_state_idx", Map.of("class_name", "StorageAttachedIndex", "target", "state"))
                        );
                assertKeys(cassandraTestRows, keyspace, "endpoint_circuit_breaker", "tenant_id:partition_key:0:none", "endpoint_id:partition_key:1:none");
                Assertions.assertThat(cassandraTestRows.query("SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = ? AND table_name = 'endpoint_circuit_breaker'", keyspace))
                        .extracting(row -> row.getString("column_name"), row -> row.getString("type"))
                        .containsExactlyInAnyOrder(
                                Assertions.tuple("tenant_id", "uuid"),
                                Assertions.tuple("endpoint_id", "uuid"),
                                Assertions.tuple("revision", "bigint"),
                                Assertions.tuple("state", "text"),
                                Assertions.tuple("opened_at", "timestamp"),
                                Assertions.tuple("open_until", "timestamp"),
                                Assertions.tuple("closed_at", "timestamp")
                        );
                Assertions.assertThat(cassandraTestRows.query("SELECT type_name, field_names FROM system_schema.types WHERE keyspace_name = ?", keyspace)).singleElement().satisfies(row -> {
                    Assertions.assertThat(row.getString("type_name")).isEqualTo("endpoint_health_signal");
                    Assertions.assertThat(row.getList("field_names", String.class)).containsExactly("event_id", "replay_count", "attempt_number", "attempted_at", "outcome", "http_status", "failure_type");
                });
                cassandraTestRows.query(
                        "INSERT INTO " + cassandraTestRows.table("delivery_attempt")
                                + " (event_id, attempt_number, attempt_id, tenant_id, endpoint_id, event_type, outcome, latency_ms, attempted_at, details, retry_count, replay_count, dead_lettered, generation_start_attempt_count)"
                                + " VALUES (?, 3, ?, ?, ?, 'audit.test', 'RETRYABLE_FAILURE', 12, ?, {'type': 'TIMEOUT', 'message': 'Webhook request timed out.'}, 1, 2, false, 1)",
                        eventId,
                        attemptId,
                        TENANT_ID,
                        ENDPOINT_ID,
                        STORED_TIME
                );
                int bucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
                cassandraTestRows.query(
                        "INSERT INTO " + cassandraTestRows.table("dead_letter_occurrence")
                                + " (bucket, row_kind, row_id, key_tenant_id, key_endpoint_id, replay_count, occurrence_id, writer_schema_id, datum_bytes, dead_lettered_at,"
                                + " expires_epoch_second, expires_nano, delivery_attempt_count, replay_datum_size, replay_counters_valid)"
                                + " VALUES (?, 0, ?, ?, ?, 2, ?, 17, 0x7f01, ?, 1767269400, 1, 4, 180, false) USING TTL 60",
                        bucket,
                        eventId,
                        TENANT_ID,
                        ENDPOINT_ID,
                        occurrenceId,
                        STORED_TIME
                );
                cassandraTestRows.insertLocator(occurrenceId, eventId, 2, 60);

                Assertions.assertThat(cassandraTemplate.selectOneById(new DeliveryAttemptKey(TENANT_ID, eventId, ENDPOINT_ID, 2, 3), DeliveryAttempt.class)).isEqualTo(audit(attemptId, eventId, TENANT_ID, STORED_TIME));
                Assertions.assertThat(deadLetterOccurrenceRepository.findById(occurrenceId)).contains(occurrence(occurrenceId, eventId, STORED_TIME, DEADLINE, false));
                Assertions.assertThat(cassandraTemplate.selectOneById(DeadLetterOccurrenceKey.locator(occurrenceId), DeadLetterOccurrence.class)).isNotNull().satisfies(locator -> {
                    Assertions.assertThat(locator.targetTenantId()).isEqualTo(TENANT_ID);
                    Assertions.assertThat(locator.targetEventId()).isEqualTo(eventId);
                    Assertions.assertThat(locator.targetEndpointId()).isEqualTo(ENDPOINT_ID);
                    Assertions.assertThat(locator.targetReplayCount()).isEqualTo(2);
                });
            } finally {
                cqlSession.execute("DROP KEYSPACE IF EXISTS " + keyspace);
            }
        }
    }

    @Test
    void preservesTheFirstAuditWithoutTtl() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean)) {
            DeliveryAttemptRepository deliveryAttemptRepository = applicationContext.getBean(DeliveryAttemptRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            UUID attemptId = UUID.randomUUID();
            DeliveryAttempt first = audit(attemptId, eventId, TENANT_ID, CANDIDATE_TIME);
            DeliveryAttempt expected = audit(attemptId, eventId, TENANT_ID, STORED_TIME);
            DeliveryAttempt duplicate = new DeliveryAttempt(
                    new DeliveryAttemptKey(TENANT_ID, eventId, ENDPOINT_ID, 2, 3),
                    UUID.randomUUID(),
                    "other.test",
                    DeliveryOutcome.RETRYABLE_FAILURE,
                    503,
                    55L,
                    STORED_TIME.plusSeconds(1),
                    Map.of("type", "HTTP_FAILURE"),
                    2,
                    3,
                    true
            );

            Assertions.assertThat(deliveryAttemptRepository.insertIfAbsent(first)).isEqualTo(expected);
            Map<String, WrittenCell> originalCells = auditCells(cassandraTestRows, eventId);
            Assertions.assertThat(originalCells.values()).allSatisfy(cell -> Assertions.assertThat(cell.ttl()).isNull());
            Assertions.assertThat(deliveryAttemptRepository.insertIfAbsent(duplicate)).isEqualTo(expected);
            Assertions.assertThat(cassandraTestRows.attemptCount(eventId.toString())).isEqualTo(1);
            Assertions.assertThat(auditCells(cassandraTestRows, eventId)).isEqualTo(originalCells);
            CassandraTemplate cassandraTemplate = applicationContext.getBean(CassandraTemplate.class);
            Assertions.assertThat(cassandraTemplate.selectOneById(first.deliveryAttemptKey(), DeliveryAttempt.class)).isEqualTo(expected);
        }
    }

    @Test
    void preservesTheFirstOccurrenceWithoutRefreshingEitherRow() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            DeadLetterOccurrence first = occurrence(UUID.randomUUID(), CANDIDATE_TIME, DEADLINE, true);
            DeadLetterOccurrence expected = occurrence(first.occurrenceId(), first.deliveryKey().eventId(), STORED_TIME, DEADLINE, true);
            UUID losingId = new DeadLetterOccurrenceIds().create(first.deliveryKey().eventId());
            DeadLetterOccurrence duplicate = new DeadLetterOccurrence(losingId, first.deliveryKey(), 2, new StoredWebhookEnvelope(23, new byte[]{22}), 5, 181, false, STORED_TIME.plusSeconds(1), DEADLINE.plusSeconds(30));

            deadLetterOccurrenceRepository.insertIfAbsent(first);
            Map<String, WrittenCell> originalCanonicalCells = canonicalCells(cassandraTestRows, first.deliveryKey().eventId());
            Map<String, WrittenCell> originalLocatorCells = locatorCells(cassandraTestRows, first.occurrenceId());
            CqlSession cqlSession = applicationContext.getBean(CqlSession.class);
            BatchStatement firstBatch = CassandraTestRows.observedStatements(cqlSession).stream().filter(BatchStatement.class::isInstance).map(BatchStatement.class::cast).findFirst().orElseThrow();
            Assertions.assertThat(firstBatch.getBatchType()).isEqualTo(DefaultBatchType.LOGGED);
            Assertions.assertThat(firstBatch).hasSize(2).allSatisfy(statement -> {
                BoundStatement boundStatement = (BoundStatement) statement;
                Assertions.assertThat(boundStatement.getInt("ttl_seconds")).isEqualTo(604);
            });
            assertInitialTtls(originalCanonicalCells);
            assertInitialTtls(originalLocatorCells);

            deadLetterOccurrenceRepository.insertIfAbsent(duplicate);
            Assertions.assertThat(deadLetterOccurrenceRepository.findById(first.occurrenceId())).contains(expected);
            Assertions.assertThat(cassandraTestRows.locatorRows(losingId)).isEmpty();
            Assertions.assertThat(cassandraTestRows.locatorRowsForEvent(first.deliveryKey().eventId())).hasSize(1);
            Assertions.assertThat(cassandraTestRows.canonicalRows(first.deliveryKey().eventId())).hasSize(1);
            assertExpiringCellsUnchanged(canonicalCells(cassandraTestRows, first.deliveryKey().eventId()), originalCanonicalCells);
            assertExpiringCellsUnchanged(locatorCells(cassandraTestRows, first.occurrenceId()), originalLocatorCells);
        }
    }

    @ParameterizedTest
    @EnumSource(ConfirmationFault.class)
    void rejectsUnconfirmedConditionalWrites(ConfirmationFault confirmationFault) {
        AtomicBoolean injectFault = new AtomicBoolean();
        AtomicInteger confirmationReads = new AtomicInteger();
        AtomicReference<String> attemptTable = new AtomicReference<>();
        try (
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start(
                        "30d",
                        CLOCK,
                        bean -> {
                            if (!(bean instanceof CqlSession cqlSession)) {
                                return bean;
                            }
                            CqlSession observedSession = Mockito.spy(cqlSession);
                            Mockito.doAnswer(invocation -> {
                                        Statement<?> statement = invocation.getArgument(0);
                                        if (!injectFault.get()) {
                                            return invocation.callRealMethod();
                                        }
                                        if (CassandraTestRows.isSelect(statement)) {
                                            confirmationReads.incrementAndGet();
                                        }
                                        if (!isConditionalWrite(statement)) {
                                            return invocation.callRealMethod();
                                        }
                                        return switch (confirmationFault) {
                                            case THROWN -> {
                                                DriverTimeoutException exception = new DriverTimeoutException("private driver diagnostic");
                                                exception.addSuppressed(new IllegalStateException("private bound value"));
                                                throw exception;
                                            }
                                            case NO_APPLIED_EVIDENCE -> cqlSession.execute("SELECT key FROM system.local");
                                            case WRONG_APPLIED_TYPE, NO_RESULT_ROW, NULL_APPLIED -> corruptAppliedEvidence((ResultSet) invocation.callRealMethod(), confirmationFault);
                                            case MISSING_ROW, WRONG_ID -> cqlSession.execute(
                                                    SimpleStatement
                                                            .newInstance(
                                                                    "INSERT INTO " + attemptTable.get() + " (tenant_id, event_id, endpoint_id, replay_count, attempt_number) VALUES (?, ?, ?, 2, 3) IF NOT EXISTS",
                                                                    TENANT_ID,
                                                                    UUID.randomUUID(),
                                                                    ENDPOINT_ID
                                                            )
                                                            .setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM)
                                                            .setSerialConsistencyLevel(DefaultConsistencyLevel.LOCAL_SERIAL)
                                            );
                                        };
                                    })
                                    .when(observedSession)
                                    .execute(Mockito.<Request>argThat(Statement.class::isInstance), Mockito.any());
                            return observedSession;
                        }
                )
        ) {
            UUID eventId = UUID.randomUUID();
            DeliveryAttemptRepository deliveryAttemptRepository = applicationContext.getBean(DeliveryAttemptRepository.class);
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            attemptTable.set(cassandraTestRows.table("delivery_attempt"));
            if (Objects.equals(confirmationFault, ConfirmationFault.WRONG_ID)) {
                deliveryAttemptRepository.insertIfAbsent(audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME));
                deadLetterOccurrenceRepository.insertIfAbsent(occurrence(eventId, STORED_TIME, DEADLINE, false));
            }
            DeliveryAttempt deliveryAttempt = audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME);
            DeadLetterOccurrence occurrence = occurrence(eventId, STORED_TIME, DEADLINE, false);

            injectFault.set(true);
            assertPersistenceFailure(() -> deliveryAttemptRepository.insertIfAbsent(deliveryAttempt), "Delivery attempt");
            assertPersistenceFailure(() -> deadLetterOccurrenceRepository.insertIfAbsent(occurrence), "Dead-letter occurrence");
            Assertions.assertThat(confirmationReads.get()).isEqualTo(Objects.equals(confirmationFault, ConfirmationFault.MISSING_ROW) || Objects.equals(confirmationFault, ConfirmationFault.WRONG_ID) ? 2 : 0);
        }
    }

    @Test
    void doesNotConfirmDuplicatesWithoutStoredIdentitiesInTheConditionalResult() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            DeliveryAttemptRepository deliveryAttemptRepository = applicationContext.getBean(DeliveryAttemptRepository.class);
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            deliveryAttemptRepository.insertIfAbsent(audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME));
            DeadLetterOccurrence first = occurrence(eventId, STORED_TIME, DEADLINE, false);
            deadLetterOccurrenceRepository.insertIfAbsent(first);
            cassandraTestRows.query("DELETE attempt_id FROM " + cassandraTestRows.table("delivery_attempt") + " WHERE event_id = ? AND replay_count = 2 AND attempt_number = 3" + CassandraTestRows.FIXTURE_ATTEMPT_KEYS, eventId);
            cassandraTestRows.query(
                    "DELETE occurrence_id FROM " + cassandraTestRows.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = 2" + CassandraTestRows.FIXTURE_OCCURRENCE_KEYS,
                    DeadLetterOccurrenceIds.bucketForEvent(eventId),
                    eventId
            );
            CqlSession cqlSession = applicationContext.getBean(CqlSession.class);
            long readsBefore = CassandraTestRows.observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count();

            DeliveryAttempt duplicateAttempt = audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME.plusSeconds(1));
            DeadLetterOccurrence duplicateOccurrence = occurrence(eventId, STORED_TIME.plusSeconds(1), DEADLINE.plusSeconds(1), false);
            assertPersistenceFailure(() -> deliveryAttemptRepository.insertIfAbsent(duplicateAttempt), "Delivery attempt");
            assertPersistenceFailure(() -> deadLetterOccurrenceRepository.insertIfAbsent(duplicateOccurrence), "Dead-letter occurrence");

            Assertions.assertThat(CassandraTestRows.observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count()).isEqualTo(readsBefore);
            Assertions.assertThat(cassandraTestRows.attempts(eventId.toString(), "attempt_id")).singleElement().satisfies(columns -> Assertions.assertThat(columns).containsEntry("attempt_id", null));
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).singleElement().satisfies(row -> Assertions.assertThat(row.isNull("occurrence_id")).isTrue());
            Assertions.assertThat(cassandraTestRows.locatorRows(first.occurrenceId())).hasSize(1);
            Assertions.assertThat(cassandraTestRows.locatorRows(duplicateOccurrence.occurrenceId())).isEmpty();
        }
    }

    @Test
    void doesNotConfirmOrRepairAnUnreadableFirstAudit() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean)) {
            DeliveryAttemptRepository repository = applicationContext.getBean(DeliveryAttemptRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            UUID attemptId = UUID.randomUUID();
            repository.insertIfAbsent(audit(attemptId, eventId, TENANT_ID, STORED_TIME));
            cassandraTestRows.query("DELETE event_type FROM " + cassandraTestRows.table("delivery_attempt") + " WHERE event_id = ? AND replay_count = 2 AND attempt_number = 3" + CassandraTestRows.FIXTURE_ATTEMPT_KEYS, eventId);
            DeliveryAttempt duplicate = audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME);

            assertPersistenceFailure(() -> repository.insertIfAbsent(duplicate), "Delivery attempt");
            Assertions.assertThat(cassandraTestRows.attempts(eventId.toString(), "attempt_id, event_type"))
                    .singleElement()
                    .satisfies(columns -> Assertions.assertThat(columns).containsEntry("attempt_id", attemptId).containsEntry("event_type", null));
        }
    }

    @Test
    void aMatchingLocatorAloneDoesNotConfirmAnOccurrenceWrite() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean)) {
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            DeadLetterOccurrence occurrence = occurrence(eventId, STORED_TIME, DEADLINE, false);
            cassandraTestRows.insertLocator(occurrence.occurrenceId(), eventId, 2, 600);
            Row locator = cassandraTestRows.locatorRows(occurrence.occurrenceId()).getFirst();

            assertPersistenceFailure(() -> repository.insertIfAbsent(occurrence), "Dead-letter occurrence");
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).isEmpty();
            assertCellUnchanged(cassandraTestRows.locatorRows(occurrence.occurrenceId()).getFirst(), locator);
        }
    }

    @Test
    void aMalformedLocatorDoesNotConfirmADuplicateOrProveACollision() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean)) {
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            DeadLetterOccurrence first = occurrence(eventId, STORED_TIME, DEADLINE, false);
            DeadLetterOccurrence duplicate = occurrence(eventId, STORED_TIME, DEADLINE.plusSeconds(30), false);
            repository.insertIfAbsent(first);
            cassandraTestRows.insertLocator(duplicate.occurrenceId(), eventId, -2, 600);
            Row malformedLocator = cassandraTestRows.locatorRows(duplicate.occurrenceId()).getFirst();

            assertPersistenceFailure(() -> repository.insertIfAbsent(duplicate), "Dead-letter occurrence");
            Assertions.assertThat(repository.findById(first.occurrenceId())).contains(first);
            Row currentLocator = cassandraTestRows.locatorRows(duplicate.occurrenceId()).getFirst();
            Assertions.assertThat(currentLocator.getInt("target_replay_count")).isEqualTo(-2);
            assertCellUnchanged(currentLocator, malformedLocator);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aMissingOrWrongBucketDoesNotConfirmADuplicateOrProveACollision(boolean missingBucket) {
        AtomicBoolean corruptBucket = new AtomicBoolean();
        try (
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start(
                        "30d",
                        CLOCK,
                        bean -> {
                            if (!(bean instanceof CqlSession cqlSession)) {
                                return bean;
                            }
                            CqlSession observedSession = Mockito.spy(cqlSession);
                            Mockito.doAnswer(invocation -> {
                                ResultSet resultSet = (ResultSet) invocation.callRealMethod();
                                return corruptBucket.get() ? withInvalidBucket(resultSet, missingBucket) : resultSet;
                            }).when(observedSession).execute(Mockito.<Request>argThat(BatchStatement.class::isInstance), Mockito.any());
                            return observedSession;
                        }
                )
        ) {
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            CqlSession cqlSession = applicationContext.getBean(CqlSession.class);
            UUID eventId = UUID.randomUUID();
            DeadLetterOccurrence first = occurrence(eventId, STORED_TIME, DEADLINE, false);
            repository.insertIfAbsent(first);
            DeadLetterOccurrence duplicate = occurrence(eventId, STORED_TIME.plusSeconds(1), DEADLINE, false);
            long readsBefore = CassandraTestRows.observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count();

            corruptBucket.set(true);
            assertPersistenceFailure(() -> repository.insertIfAbsent(duplicate), "Dead-letter occurrence");
            cassandraTestRows.insertLocator(duplicate.occurrenceId(), eventId, 3, 600);

            assertPersistenceFailure(() -> repository.insertIfAbsent(duplicate), "Dead-letter occurrence");
            Assertions.assertThat(CassandraTestRows.observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count()).isEqualTo(readsBefore);
            Assertions.assertThat(repository.findById(first.occurrenceId())).contains(first);
        }
    }

    @Test
    void sendsConditionalWritesAndMappedReadsWithTheRequiredRequestPolicies() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            UUID eventId = UUID.randomUUID();
            applicationContext.getBean(DeliveryAttemptRepository.class).insertIfAbsent(audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME));
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence occurrence = occurrence(eventId, STORED_TIME, DEADLINE, false);
            deadLetterOccurrenceRepository.insertIfAbsent(occurrence);
            Assertions.assertThat(deadLetterOccurrenceRepository.findById(occurrence.occurrenceId())).contains(occurrence);
            Assertions.assertThat(deadLetterOccurrenceRepository.findLatestByDeliveryKey(CassandraTestRows.deliveryKey(eventId))).contains(occurrence);

            CqlSession cqlSession = applicationContext.getBean(CqlSession.class);
            List<Statement<?>> statements = CassandraTestRows.observedStatements(cqlSession);
            List<Statement<?>> conditionalWrites = statements.stream().filter(CassandraRepositoryIntegrationTests::isConditionalWrite).toList();
            Assertions.assertThat(conditionalWrites).hasSize(2).allSatisfy(statement -> {
                Assertions.assertThat(statement.getConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_QUORUM);
                Assertions.assertThat(statement.getSerialConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_SERIAL);
                Assertions.assertThat(statement.isIdempotent()).isFalse();
                Assertions.assertThat(statement.isTracing()).isFalse();
            });
            List<Statement<?>> reads = statements.stream().filter(CassandraTestRows::isSelect).toList();
            Assertions.assertThat(reads).hasSizeGreaterThanOrEqualTo(4).allSatisfy(statement -> {
                DriverExecutionProfile driverExecutionProfile = Objects.requireNonNullElse(statement.getExecutionProfile(), cqlSession.getContext().getConfig().getDefaultProfile());
                ConsistencyLevel consistencyLevel = Objects.requireNonNullElseGet(statement.getConsistencyLevel(), () -> DefaultConsistencyLevel.valueOf(driverExecutionProfile.getString(DefaultDriverOption.REQUEST_CONSISTENCY)));
                Assertions.assertThat(consistencyLevel).isEqualTo(DefaultConsistencyLevel.LOCAL_QUORUM);
                Assertions.assertThat(statement.isTracing()).isFalse();
            });
        }
    }

    @Test
    void sendsTheAttemptInsertAsAConditionalInsertOfTheMappedEntityColumns() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            DeliveryAttemptRepository deliveryAttemptRepository = applicationContext.getBean(DeliveryAttemptRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            DeliveryAttempt withoutHttpStatus = audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME);
            DeliveryAttempt withHttpStatus = new DeliveryAttempt(
                    new DeliveryAttemptKey(TENANT_ID, eventId, ENDPOINT_ID, 2, 4),
                    UUID.randomUUID(),
                    "audit.test",
                    DeliveryOutcome.RETRYABLE_FAILURE,
                    503,
                    55L,
                    STORED_TIME.plusSeconds(1),
                    Map.of("type", "HTTP_FAILURE"),
                    2,
                    1,
                    true
            );

            deliveryAttemptRepository.insertIfAbsent(withoutHttpStatus);
            deliveryAttemptRepository.insertIfAbsent(withHttpStatus);

            List<String> attemptInserts = CassandraTestRows.observedStatements(applicationContext.getBean(CqlSession.class)).stream().filter(CassandraRepositoryIntegrationTests::isConditionalWrite).map(CassandraTestRows::cql).toList();
            Assertions.assertThat(attemptInserts)
                    .hasSize(2)
                    .allSatisfy(cql -> Assertions.assertThat(cql).startsWith("INSERT INTO " + cassandraTestRows.table("delivery_attempt") + " (").endsWith(" IF NOT EXISTS").doesNotContain("USING TTL"));
            Assertions.assertThat(insertedColumns(attemptInserts.getFirst())).containsExactlyInAnyOrderElementsOf(ATTEMPT_COLUMNS.stream().filter(column -> !Objects.equals(column, "http_status")).toList());
            Assertions.assertThat(insertedColumns(attemptInserts.getLast())).containsExactlyInAnyOrderElementsOf(ATTEMPT_COLUMNS);
            CassandraTemplate cassandraTemplate = applicationContext.getBean(CassandraTemplate.class);
            Assertions.assertThat(cassandraTemplate.selectOneById(withoutHttpStatus.deliveryAttemptKey(), DeliveryAttempt.class)).isEqualTo(withoutHttpStatus);
            Assertions.assertThat(cassandraTemplate.selectOneById(withHttpStatus.deliveryAttemptKey(), DeliveryAttempt.class)).isEqualTo(withHttpStatus);
        }
    }

    private static boolean isConditionalWrite(Statement<?> statement) {
        return statement instanceof BatchStatement || Strings.CI.startsWith(CassandraTestRows.cql(statement), "INSERT");
    }

    private static List<String> insertedColumns(String cql) {
        return Arrays.stream(cql.substring(cql.indexOf('(') + 1, cql.indexOf(')')).split(",")).map(String::strip).toList();
    }

    private static void assertPersistenceFailure(Runnable write, String subject) {
        Assertions.assertThatThrownBy(write::run)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage(subject + " persistence not confirmed")
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }

    private static List<String> tablesIn(CqlSession cqlSession, String keyspace) {
        return cqlSession.execute(SimpleStatement.newInstance("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", keyspace)).all().stream().map(row -> row.getString("table_name")).toList();
    }

    private static void assertKeys(CassandraTestRows cassandraTestRows, String keyspace, String table, String... expectedKeys) {
        List<String> keys = cassandraTestRows
                .query("SELECT column_name, kind, position, clustering_order FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?", keyspace, table)
                .stream()
                .filter(row -> !Objects.equals(row.getString("kind"), "regular"))
                .map(row -> "%s:%s:%d:%s".formatted(row.getString("column_name"), row.getString("kind"), row.getInt("position"), row.getString("clustering_order")))
                .toList();
        Assertions.assertThat(keys).containsExactlyInAnyOrder(expectedKeys);
    }

    // The dead-letter batch reads the [applied] column type from the result set. The mapped attempt insert reads it from the first row.
    // Spring Data reads wasApplied() before it copies the rows, so the spy answers it from the result read before the row is consumed.
    private static ResultSet corruptAppliedEvidence(ResultSet resultSet, ConfirmationFault confirmationFault) {
        ResultSet observedResultSet = Mockito.spy(resultSet);
        boolean applied = resultSet.wasApplied();
        Row firstRow = resultSet.one();
        Row observedRow = null;
        if (Objects.equals(confirmationFault, ConfirmationFault.WRONG_APPLIED_TYPE)) {
            ColumnDefinitions columnDefinitions = Mockito.spy(resultSet.getColumnDefinitions());
            int appliedIndex = columnDefinitions.firstIndexOf("[applied]");
            ColumnDefinition columnDefinition = Mockito.spy(columnDefinitions.get(appliedIndex));
            Mockito.doReturn(DataTypes.TEXT).when(columnDefinition).getType();
            Mockito.doReturn(columnDefinition).when(columnDefinitions).get(appliedIndex);
            Mockito.doReturn(columnDefinitions).when(observedResultSet).getColumnDefinitions();
            observedRow = Mockito.spy(firstRow);
            Mockito.doReturn(columnDefinitions).when(observedRow).getColumnDefinitions();
        } else if (Objects.equals(confirmationFault, ConfirmationFault.NULL_APPLIED)) {
            observedRow = Mockito.spy(firstRow);
            Mockito.doReturn(true).when(observedRow).isNull(Mockito.anyInt());
            Mockito.doReturn(true).when(observedRow).isNull("[applied]");
            Mockito.doReturn(true).when(observedRow).isNull(CqlIdentifier.fromInternal("[applied]"));
        }
        Mockito.doReturn(observedRow, (Object) null).when(observedResultSet).one();
        Mockito.doReturn(1).when(observedResultSet).getAvailableWithoutFetching();
        Mockito.doReturn(applied).when(observedResultSet).wasApplied();
        return observedResultSet;
    }

    private static ResultSet withInvalidBucket(ResultSet resultSet, boolean missingBucket) {
        ResultSet observedResultSet = Mockito.spy(resultSet);
        Mockito.doAnswer(invocation -> {
            Row row = (Row) invocation.callRealMethod();
            if (Objects.isNull(row)) {
                return null;
            }
            Row observedRow = Mockito.spy(row);
            if (missingBucket) {
                Mockito.doReturn(true).when(observedRow).isNull("bucket");
            } else {
                Mockito.doReturn(row.getInt("bucket") ^ 1).when(observedRow).getInt("bucket");
            }
            return observedRow;
        }).when(observedResultSet).one();
        return observedResultSet;
    }

    private static Map<String, WrittenCell> auditCells(CassandraTestRows cassandraTestRows, UUID eventId) {
        return writtenCells(
                cassandraTestRows,
                "delivery_attempt",
                List.of("attempt_id", "event_type", "outcome", "http_status", "latency_ms", "attempted_at", "details", "retry_count", "generation_start_attempt_count", "dead_lettered"),
                "event_id = ? AND replay_count = 2 AND attempt_number = 3" + CassandraTestRows.FIXTURE_ATTEMPT_KEYS,
                eventId
        );
    }

    private static Map<String, WrittenCell> canonicalCells(CassandraTestRows cassandraTestRows, UUID eventId) {
        return writtenCells(
                cassandraTestRows,
                "dead_letter_occurrence",
                CANONICAL_COLUMNS,
                "bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = 2" + CassandraTestRows.FIXTURE_OCCURRENCE_KEYS,
                DeadLetterOccurrenceIds.bucketForEvent(eventId),
                eventId
        );
    }

    private static Map<String, WrittenCell> locatorCells(CassandraTestRows cassandraTestRows, UUID occurrenceId) {
        return writtenCells(
                cassandraTestRows,
                "dead_letter_occurrence",
                LOCATOR_COLUMNS,
                "bucket = ? AND row_kind = 1 AND row_id = ? AND replay_count = -1" + CassandraTestRows.LOCATOR_KEYS,
                DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId),
                occurrenceId
        );
    }

    private static Map<String, WrittenCell> writtenCells(CassandraTestRows cassandraTestRows, String table, List<String> columns, String keyPredicate, Object... keyValues) {
        String projection = columns.stream().map("%1$s, WRITETIME(%1$s) AS %1$s_written_at, TTL(%1$s) AS %1$s_ttl"::formatted).collect(Collectors.joining(", "));
        List<Row> rows = cassandraTestRows.query("SELECT " + projection + " FROM " + cassandraTestRows.table(table) + " WHERE " + keyPredicate, keyValues);
        Assertions.assertThat(rows).hasSize(1);
        Row row = rows.getFirst();
        return columns.stream().collect(Collectors.toMap(column -> column, column -> new WrittenCell(row.getObject(column), (Long) row.getObject(column + "_written_at"), (Integer) row.getObject(column + "_ttl"))));
    }

    private static void assertInitialTtls(Map<String, WrittenCell> cells) {
        cells.forEach((column, cell) -> Assertions.assertThat(cell.ttl()).as(column).isPositive());
    }

    private static void assertExpiringCellsUnchanged(Map<String, WrittenCell> currentCells, Map<String, WrittenCell> originalCells) {
        Assertions.assertThat(currentCells).containsOnlyKeys(originalCells.keySet());
        originalCells.forEach((column, originalCell) -> {
            WrittenCell currentCell = currentCells.get(column);
            Assertions.assertThat(currentCell.value()).as(column).isEqualTo(originalCell.value());
            Assertions.assertThat(currentCell.writeTime()).as(column).isEqualTo(originalCell.writeTime());
            Integer initialTtl = originalCell.ttl();
            if (Objects.isNull(initialTtl)) {
                Assertions.assertThat(currentCell.ttl()).as(column).isNull();
            } else {
                Assertions.assertThat(currentCell.ttl()).as(column).isPositive().isLessThanOrEqualTo(initialTtl);
            }
        });
    }

    private static void assertCellUnchanged(Row current, Row original) {
        Assertions.assertThat(current.getLong("written_at")).isEqualTo(original.getLong("written_at"));
        Assertions.assertThat(current.getInt("ttl")).isPositive().isLessThanOrEqualTo(original.getInt("ttl"));
    }

    private static DeliveryAttempt audit(UUID attemptId, UUID eventId, UUID tenantId, Instant attemptedAt) {
        return new DeliveryAttempt(
                new DeliveryAttemptKey(tenantId, eventId, ENDPOINT_ID, 2, 3),
                attemptId,
                "audit.test",
                DeliveryOutcome.RETRYABLE_FAILURE,
                null,
                12L,
                attemptedAt,
                Map.of("type", "TIMEOUT", "message", "Webhook request timed out."),
                1,
                1,
                false
        );
    }

    private static DeadLetterOccurrence occurrence(UUID eventId, Instant deadLetteredAt, Instant expiresAt, boolean replayCountersValid) {
        return occurrence(new DeadLetterOccurrenceIds().create(eventId), eventId, deadLetteredAt, expiresAt, replayCountersValid);
    }

    private static DeadLetterOccurrence occurrence(UUID occurrenceId, UUID eventId, Instant deadLetteredAt, Instant expiresAt, boolean replayCountersValid) {
        return new DeadLetterOccurrence(occurrenceId, CassandraTestRows.deliveryKey(eventId), 2, new StoredWebhookEnvelope(17, new byte[]{0x7f, 1}), 4, 180, replayCountersValid, deadLetteredAt, expiresAt);
    }

    private record WrittenCell(@Nullable Object value, @Nullable Long writeTime, @Nullable Integer ttl) {}

    private enum ConfirmationFault {
        THROWN, NO_APPLIED_EVIDENCE, WRONG_APPLIED_TYPE, NO_RESULT_ROW, NULL_APPLIED, MISSING_ROW, WRONG_ID
    }
}
