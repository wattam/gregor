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
import org.springframework.data.cassandra.repository.CassandraRepository;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
    private static final List<String> LOCATOR_COLUMNS = List.of("target_tenant_id", "target_event_id", "target_endpoint_id", "target_replay_count");

    @Test
    void createsTheCurrentSchemaOnFirstReadAndMapsRowsWrittenInThatSchema() {
        String keyspace = "it_cassandra_" + UUID.randomUUID().toString().replace("-", "");
        UUID eventId = UUID.randomUUID();
        UUID attemptId = UUID.randomUUID();
        UUID occurrenceId = new DeadLetterOccurrenceIds().create(eventId);
        try (CqlSession cqlSession = LiveTestApplication.directSession()) {
            try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean, "--gregor.cassandra.keyspace=" + keyspace)) {
                DeliveryAttemptRepository deliveryAttemptRepository = applicationContext.getBean(DeliveryAttemptRepository.class);
                DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
                Assertions.assertThat(tablesIn(cqlSession, keyspace)).isEmpty();

                Assertions.assertThat(deadLetterOccurrenceRepository.findById(occurrenceId)).isEmpty();

                Assertions.assertThat(applicationContext.getBean(CqlSession.class).getKeyspace()).isEmpty();
                Assertions.assertThat(tablesIn(cqlSession, keyspace)).containsExactlyInAnyOrder("delivery_attempt", "dead_letter_occurrence");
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
                cassandraTestRows.query(
                        "INSERT INTO " + cassandraTestRows.table("delivery_attempt")
                                + " (event_id, attempt_number, attempt_id, tenant_id, endpoint_id, event_type, outcome, latency_ms, attempted_at, details, retry_count, replay_count, dead_lettered, generation_start_attempt_count)"
                                + " VALUES (?, 3, ?, ?, ?, 'audit.test', 'SUCCEEDED', 12, ?, {'type': 'test'}, 1, 2, false, 1)",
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

                Assertions.assertThat(deliveryAttemptRepository.findById(new DeliveryAttemptKey(TENANT_ID, eventId, ENDPOINT_ID, 2, 3))).contains(audit(attemptId, eventId, TENANT_ID, STORED_TIME));
                Assertions.assertThat(deadLetterOccurrenceRepository.findById(occurrenceId)).contains(occurrence(occurrenceId, eventId, STORED_TIME, DEADLINE, false));
                Assertions.assertThat(deadLetterOccurrenceRepository.findById(DeadLetterOccurrenceKey.locator(occurrenceId))).get().satisfies(locator -> {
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

    @ParameterizedTest
    @EnumSource(WriteMethod.class)
    void returnsTheFirstAuditAndKeepsBulkOrderAndPartialProgress(WriteMethod writeMethod) {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean)) {
            CassandraRepository<DeliveryAttempt, DeliveryAttemptKey> cassandraRepository = applicationContext.getBean(DeliveryAttemptRepository.class);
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
                    Map.of("type", "other"),
                    2,
                    3,
                    true
            );

            Assertions.assertThat(writeMethod.single(cassandraRepository, first)).isEqualTo(expected);
            Map<String, WrittenCell> originalCells = auditCells(cassandraTestRows, eventId);
            Assertions.assertThat(originalCells.values()).allSatisfy(cell -> Assertions.assertThat(cell.ttl()).isNull());
            WriteMethod duplicateWriteMethod = writeMethod == WriteMethod.SAVE ? WriteMethod.INSERT : WriteMethod.SAVE;
            Assertions.assertThat(duplicateWriteMethod.single(cassandraRepository, duplicate)).isEqualTo(expected);
            Assertions.assertThat(cassandraTestRows.attemptCount(eventId.toString())).isEqualTo(1);
            Assertions.assertThat(auditCells(cassandraTestRows, eventId)).isEqualTo(originalCells);

            UUID bulkEventId = UUID.randomUUID();
            UUID bulkAttemptId = UUID.randomUUID();
            DeliveryAttempt bulkFirst = audit(bulkAttemptId, bulkEventId, TENANT_ID, CANDIDATE_TIME);
            DeliveryAttempt bulkExpected = audit(bulkAttemptId, bulkEventId, TENANT_ID, STORED_TIME);
            DeliveryAttempt bulkDuplicate = audit(UUID.randomUUID(), bulkEventId, TENANT_ID, STORED_TIME.plusSeconds(1));
            DeliveryAttempt bulkLast = audit(UUID.randomUUID(), UUID.randomUUID(), 1, TENANT_ID, STORED_TIME);
            Assertions.assertThat(writeMethod.bulk(cassandraRepository, List.of(bulkFirst, bulkDuplicate, bulkLast))).containsExactly(bulkExpected, bulkExpected, bulkLast);
            Assertions.assertThat(cassandraTestRows.attempts(bulkEventId.toString(), "attempt_id")).containsExactly(Map.of("attempt_id", bulkAttemptId));
            Assertions.assertThat(cassandraRepository.findById(new DeliveryAttemptKey(TENANT_ID, bulkLast.eventId(), ENDPOINT_ID, 2, 1))).contains(bulkLast);

            UUID invalidEventId = UUID.randomUUID();
            DeliveryAttempt invalid = audit(UUID.randomUUID(), invalidEventId, null, STORED_TIME);
            for (DeliveryAttempt failingItem : Stream.of(null, invalid).toList()) {
                DeliveryAttempt confirmed = audit(UUID.randomUUID(), UUID.randomUUID(), TENANT_ID, STORED_TIME);
                DeliveryAttempt later = audit(UUID.randomUUID(), UUID.randomUUID(), 1, TENANT_ID, STORED_TIME);
                String message = Objects.isNull(failingItem) ? "Entity must not be null" : "Invalid delivery attempt candidate";
                Assertions.assertThatIllegalArgumentException().isThrownBy(() -> writeMethod.bulk(cassandraRepository, stopAfter(confirmed, failingItem, later))).withMessage(message).withNoCause();
                Assertions.assertThat(cassandraRepository.findById(new DeliveryAttemptKey(TENANT_ID, confirmed.eventId(), ENDPOINT_ID, 2, 3))).contains(confirmed);
                Assertions.assertThat(cassandraTestRows.attempts(later.eventId().toString(), "attempt_id")).isEmpty();
            }
            Assertions.assertThat(cassandraTestRows.attempts(invalidEventId.toString(), "attempt_id")).isEmpty();
            DeliveryAttempt corrected = audit(UUID.randomUUID(), invalidEventId, TENANT_ID, STORED_TIME);
            Assertions.assertThat(writeMethod.single(cassandraRepository, corrected)).isEqualTo(corrected);
        }
    }

    @ParameterizedTest
    @EnumSource(WriteMethod.class)
    void returnsTheFirstOccurrenceWithoutRefreshingEitherRowAndStopsBulkOnFailure(WriteMethod writeMethod) {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            DeadLetterOccurrence first = occurrence(UUID.randomUUID(), CANDIDATE_TIME, DEADLINE, true);
            DeadLetterOccurrence expected = occurrence(first.occurrenceId(), first.deliveryKey().eventId(), STORED_TIME, DEADLINE, true);
            UUID losingId = new DeadLetterOccurrenceIds().create(first.deliveryKey().eventId());
            DeadLetterOccurrence duplicate = new DeadLetterOccurrence(losingId, first.deliveryKey(), 2, new StoredWebhookEnvelope(23, new byte[]{22}), 5, 181, false, STORED_TIME.plusSeconds(1), DEADLINE.plusSeconds(30));

            Assertions.assertThat(writeMethod.single(deadLetterOccurrenceRepository, first)).isEqualTo(expected);
            Map<String, WrittenCell> originalCanonicalCells = canonicalCells(cassandraTestRows, first.deliveryKey().eventId());
            Map<String, WrittenCell> originalLocatorCells = locatorCells(cassandraTestRows, first.occurrenceId());
            CqlSession cqlSession = applicationContext.getBean(CqlSession.class);
            BatchStatement firstBatch = observedStatements(cqlSession).stream().filter(BatchStatement.class::isInstance).map(BatchStatement.class::cast).findFirst().orElseThrow();
            Assertions.assertThat(firstBatch.getBatchType()).isEqualTo(DefaultBatchType.LOGGED);
            Assertions.assertThat(firstBatch).hasSize(2).allSatisfy(statement -> {
                BoundStatement boundStatement = (BoundStatement) statement;
                Assertions.assertThat(boundStatement.getInt("ttl_seconds")).isEqualTo(604);
            });
            assertInitialTtls(originalCanonicalCells);
            assertInitialTtls(originalLocatorCells);

            Assertions.assertThat(writeMethod.single(deadLetterOccurrenceRepository, duplicate)).isEqualTo(expected);
            Assertions.assertThat(deadLetterOccurrenceRepository.findById(first.occurrenceId())).contains(expected);
            Assertions.assertThat(cassandraTestRows.locatorRows(losingId)).isEmpty();
            Assertions.assertThat(cassandraTestRows.locatorRowsForEvent(first.deliveryKey().eventId())).hasSize(1);
            Assertions.assertThat(cassandraTestRows.canonicalRows(first.deliveryKey().eventId())).hasSize(1);
            assertExpiringCellsUnchanged(canonicalCells(cassandraTestRows, first.deliveryKey().eventId()), originalCanonicalCells);
            assertExpiringCellsUnchanged(locatorCells(cassandraTestRows, first.occurrenceId()), originalLocatorCells);

            DeadLetterOccurrence bulkFirst = occurrence(UUID.randomUUID(), CANDIDATE_TIME, DEADLINE, true);
            DeadLetterOccurrence bulkExpected = occurrence(bulkFirst.occurrenceId(), bulkFirst.deliveryKey().eventId(), STORED_TIME, DEADLINE, true);
            DeadLetterOccurrence bulkDuplicate = occurrence(bulkFirst.deliveryKey().eventId(), STORED_TIME.plusSeconds(1), DEADLINE.plusSeconds(30), true);
            DeadLetterOccurrence bulkLast = occurrence(UUID.randomUUID(), STORED_TIME, DEADLINE, false);
            Assertions.assertThat(writeMethod.bulk(deadLetterOccurrenceRepository, List.of(bulkFirst, bulkDuplicate, bulkLast))).containsExactly(bulkExpected, bulkExpected, bulkLast);
            Assertions.assertThat(cassandraTestRows.locatorRowsForEvent(bulkFirst.deliveryKey().eventId())).hasSize(1);
            Assertions.assertThat(cassandraTestRows.locatorRows(bulkDuplicate.occurrenceId())).isEmpty();

            DeadLetterOccurrence confirmed = occurrence(UUID.randomUUID(), STORED_TIME, DEADLINE, false);
            DeadLetterOccurrence later = occurrence(UUID.randomUUID(), STORED_TIME, DEADLINE, false);
            Assertions.assertThatIllegalArgumentException().isThrownBy(() -> writeMethod.bulk(deadLetterOccurrenceRepository, stopAfter(confirmed, null, later))).withMessage("Entity must not be null").withNoCause();
            Assertions.assertThat(deadLetterOccurrenceRepository.findById(confirmed.occurrenceId())).contains(confirmed);
            Assertions.assertThat(cassandraTestRows.canonicalRows(later.deliveryKey().eventId())).isEmpty();
            Assertions.assertThat(cassandraTestRows.locatorRows(later.occurrenceId())).isEmpty();

            DeadLetterOccurrence nextConfirmed = occurrence(UUID.randomUUID(), STORED_TIME, DEADLINE, false);
            DeadLetterOccurrence expired = occurrence(UUID.randomUUID(), NOW.minusSeconds(1), NOW, false);
            Assertions.assertThatIllegalStateException().isThrownBy(() -> writeMethod.bulk(deadLetterOccurrenceRepository, stopAfter(nextConfirmed, expired, later))).withMessage("Dead-letter occurrence expired").withNoCause();
            Assertions.assertThat(deadLetterOccurrenceRepository.findById(nextConfirmed.occurrenceId())).contains(nextConfirmed);
            Assertions.assertThat(cassandraTestRows.canonicalRows(expired.deliveryKey().eventId())).isEmpty();
            Assertions.assertThat(cassandraTestRows.locatorRows(expired.occurrenceId())).isEmpty();
            Assertions.assertThat(cassandraTestRows.canonicalRows(later.deliveryKey().eventId())).isEmpty();
            Assertions.assertThat(cassandraTestRows.locatorRows(later.occurrenceId())).isEmpty();
        }
    }

    @ParameterizedTest
    @EnumSource(ConfirmationFault.class)
    void doesNotReturnTheCandidateWhenTheConditionalWriteCannotBeConfirmed(ConfirmationFault confirmationFault) {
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
            if (confirmationFault == ConfirmationFault.WRONG_ID) {
                deliveryAttemptRepository.save(audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME));
                deadLetterOccurrenceRepository.save(occurrence(eventId, STORED_TIME, DEADLINE, false));
            }
            DeliveryAttempt deliveryAttempt = audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME);
            DeadLetterOccurrence occurrence = occurrence(eventId, STORED_TIME, DEADLINE, false);

            injectFault.set(true);
            assertPersistenceFailure(() -> deliveryAttemptRepository.save(deliveryAttempt), "Delivery attempt");
            assertPersistenceFailure(() -> deadLetterOccurrenceRepository.insert(occurrence), "Dead-letter occurrence");
            Assertions.assertThat(confirmationReads.get()).isEqualTo(confirmationFault == ConfirmationFault.MISSING_ROW || confirmationFault == ConfirmationFault.WRONG_ID ? 2 : 0);
        }
    }

    @Test
    void doesNotConfirmDuplicatesWithoutStoredIdentitiesInTheConditionalResult() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            DeliveryAttemptRepository deliveryAttemptRepository = applicationContext.getBean(DeliveryAttemptRepository.class);
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            deliveryAttemptRepository.save(audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME));
            DeadLetterOccurrence first = deadLetterOccurrenceRepository.save(occurrence(eventId, STORED_TIME, DEADLINE, false));
            cassandraTestRows.query("DELETE attempt_id FROM " + cassandraTestRows.table("delivery_attempt") + " WHERE event_id = ? AND replay_count = 2 AND attempt_number = 3" + CassandraTestRows.FIXTURE_ATTEMPT_KEYS, eventId);
            cassandraTestRows.query(
                    "DELETE occurrence_id FROM " + cassandraTestRows.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = 2" + CassandraTestRows.FIXTURE_OCCURRENCE_KEYS,
                    DeadLetterOccurrenceIds.bucketForEvent(eventId),
                    eventId
            );
            CqlSession cqlSession = applicationContext.getBean(CqlSession.class);
            long readsBefore = observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count();

            DeliveryAttempt duplicateAttempt = audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME.plusSeconds(1));
            DeadLetterOccurrence duplicateOccurrence = occurrence(eventId, STORED_TIME.plusSeconds(1), DEADLINE.plusSeconds(1), false);
            assertPersistenceFailure(() -> deliveryAttemptRepository.insertIfAbsent(duplicateAttempt), "Delivery attempt");
            assertPersistenceFailure(() -> deadLetterOccurrenceRepository.insertIfAbsent(duplicateOccurrence), "Dead-letter occurrence");

            Assertions.assertThat(observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count()).isEqualTo(readsBefore);
            Assertions.assertThat(cassandraTestRows.attempts(eventId.toString(), "attempt_id")).singleElement().satisfies(columns -> Assertions.assertThat(columns).containsEntry("attempt_id", null));
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).singleElement().satisfies(row -> Assertions.assertThat(row.isNull("occurrence_id")).isTrue());
            Assertions.assertThat(cassandraTestRows.locatorRows(first.occurrenceId())).hasSize(1);
            Assertions.assertThat(cassandraTestRows.locatorRows(duplicateOccurrence.occurrenceId())).isEmpty();
        }
    }

    @Test
    void doesNotReturnOrRepairAnUnreadableFirstAudit() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean)) {
            DeliveryAttemptRepository repository = applicationContext.getBean(DeliveryAttemptRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID eventId = UUID.randomUUID();
            UUID attemptId = UUID.randomUUID();
            repository.save(audit(attemptId, eventId, TENANT_ID, STORED_TIME));
            cassandraTestRows.query("DELETE event_type FROM " + cassandraTestRows.table("delivery_attempt") + " WHERE event_id = ? AND replay_count = 2 AND attempt_number = 3" + CassandraTestRows.FIXTURE_ATTEMPT_KEYS, eventId);
            DeliveryAttempt duplicate = audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME);

            for (WriteMethod writeMethod : WriteMethod.values()) {
                assertPersistenceFailure(() -> writeMethod.single(repository, duplicate), "Delivery attempt");
            }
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

            assertPersistenceFailure(() -> repository.save(occurrence), "Dead-letter occurrence");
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
            repository.save(first);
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
    @ValueSource(booleans = {
            false,
            true
    })
    void aMissingOrWrongBucketDoesNotConfirmADuplicateOrProveACollision(boolean missingBucket) {
        AtomicBoolean corruptBucket = new AtomicBoolean();
        try (
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start(
                        "30d",
                        CLOCK, bean -> {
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
            DeadLetterOccurrence first = repository.save(occurrence(eventId, STORED_TIME, DEADLINE, false));
            DeadLetterOccurrence duplicate = occurrence(eventId, STORED_TIME.plusSeconds(1), DEADLINE, false);
            long readsBefore = observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count();

            corruptBucket.set(true);
            assertPersistenceFailure(() -> repository.save(duplicate), "Dead-letter occurrence");
            cassandraTestRows.insertLocator(duplicate.occurrenceId(), eventId, 3, 600);

            assertPersistenceFailure(() -> repository.insertIfAbsent(duplicate), "Dead-letter occurrence");
            Assertions.assertThat(observedStatements(cqlSession).stream().filter(CassandraTestRows::isSelect).count()).isEqualTo(readsBefore);
            Assertions.assertThat(repository.findById(first.occurrenceId())).contains(first);
        }
    }

    @Test
    void sendsConditionalWritesAndMappedReadsWithTheRequiredRequestPolicies() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            UUID eventId = UUID.randomUUID();
            applicationContext.getBean(DeliveryAttemptRepository.class).save(audit(UUID.randomUUID(), eventId, TENANT_ID, STORED_TIME));
            DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence occurrence = occurrence(eventId, STORED_TIME, DEADLINE, false);
            deadLetterOccurrenceRepository.insert(occurrence);
            Assertions.assertThat(deadLetterOccurrenceRepository.findById(occurrence.occurrenceId())).contains(occurrence);
            Assertions.assertThat(deadLetterOccurrenceRepository.findLatestByDeliveryKey(CassandraTestRows.deliveryKey(eventId))).contains(occurrence);

            CqlSession cqlSession = applicationContext.getBean(CqlSession.class);
            List<Statement<?>> statements = observedStatements(cqlSession);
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

    private static boolean isConditionalWrite(Statement<?> statement) {
        return statement instanceof BatchStatement || Strings.CI.startsWith(CassandraTestRows.cql(statement), "INSERT");
    }

    private static void assertPersistenceFailure(Runnable write, String subject) {
        Assertions.assertThatThrownBy(write::run)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage(subject + " persistence not confirmed")
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }

    private static List<Statement<?>> observedStatements(CqlSession cqlSession) {
        return Mockito
                .mockingDetails(cqlSession)
                .getInvocations()
                .stream()
                .filter(invocation -> Objects.equals(invocation.getMethod().getName(), "execute") && invocation.getArguments().length == 2 && invocation.getArgument(0) instanceof Statement<?>)
                .<Statement<?>>map(invocation -> invocation.getArgument(0))
                .toList();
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

    private static ResultSet corruptAppliedEvidence(ResultSet resultSet, ConfirmationFault confirmationFault) {
        ResultSet observedResultSet = Mockito.spy(resultSet);
        if (confirmationFault == ConfirmationFault.WRONG_APPLIED_TYPE) {
            ColumnDefinitions columnDefinitions = Mockito.spy(resultSet.getColumnDefinitions());
            int appliedIndex = columnDefinitions.firstIndexOf("[applied]");
            ColumnDefinition columnDefinition = Mockito.spy(columnDefinitions.get(appliedIndex));
            Mockito.doReturn(DataTypes.TEXT).when(columnDefinition).getType();
            Mockito.doReturn(columnDefinition).when(columnDefinitions).get(appliedIndex);
            Mockito.doReturn(columnDefinitions).when(observedResultSet).getColumnDefinitions();
        } else if (confirmationFault == ConfirmationFault.NO_RESULT_ROW) {
            Mockito.doReturn(null).when(observedResultSet).one();
        } else {
            Row row = Mockito.spy(resultSet.one());
            Mockito.doReturn(true).when(row).isNull(Mockito.anyInt());
            Mockito.doReturn(true).when(row).isNull("[applied]");
            Mockito.doReturn(true).when(row).isNull(CqlIdentifier.fromInternal("[applied]"));
            Mockito.doReturn(row).when(observedResultSet).one();
        }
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
        return audit(attemptId, eventId, 3, tenantId, attemptedAt);
    }

    private static DeliveryAttempt audit(UUID attemptId, UUID eventId, int attemptNumber, UUID tenantId, Instant attemptedAt) {
        return new DeliveryAttempt(new DeliveryAttemptKey(tenantId, eventId, ENDPOINT_ID, 2, attemptNumber), attemptId, "audit.test", DeliveryOutcome.SUCCEEDED, null, 12L, attemptedAt, Map.of("type", "test"), 1, 1, false);
    }

    private static DeadLetterOccurrence occurrence(UUID eventId, Instant deadLetteredAt, Instant expiresAt, boolean replayCountersValid) {
        return occurrence(new DeadLetterOccurrenceIds().create(eventId), eventId, deadLetteredAt, expiresAt, replayCountersValid);
    }

    private static DeadLetterOccurrence occurrence(UUID occurrenceId, UUID eventId, Instant deadLetteredAt, Instant expiresAt, boolean replayCountersValid) {
        return new DeadLetterOccurrence(occurrenceId, CassandraTestRows.deliveryKey(eventId), 2, new StoredWebhookEnvelope(17, new byte[]{0x7f, 1}), 4, 180, replayCountersValid, deadLetteredAt, expiresAt);
    }

    private static <T> Iterable<T> stopAfter(T first, T failing, T later) {
        return () -> Stream
                .of(first, failing, later)
                .peek(item -> {
                    if (Objects.equals(item, later)) {
                        throw new AssertionError("Bulk write accessed an item after the failing item");
                    }
                })
                .iterator();
    }

    private record WrittenCell(@Nullable Object value, @Nullable Long writeTime, @Nullable Integer ttl) {}

    private enum ConfirmationFault {
        THROWN, NO_APPLIED_EVIDENCE, WRONG_APPLIED_TYPE, NO_RESULT_ROW, NULL_APPLIED, MISSING_ROW, WRONG_ID
    }

    private enum WriteMethod {
        SAVE, INSERT;

        <T> T single(CassandraRepository<T, ?> cassandraRepository, T candidate) {
            return switch (this) {
                case SAVE -> cassandraRepository.save(candidate);
                case INSERT -> cassandraRepository.insert(candidate);
            };
        }

        <T> List<T> bulk(CassandraRepository<T, ?> cassandraRepository, Iterable<T> candidates) {
            return switch (this) {
                case SAVE -> cassandraRepository.saveAll(candidates);
                case INSERT -> cassandraRepository.insert(candidates);
            };
        }
    }
}
