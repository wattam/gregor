package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.DeliveryOutcome;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.config.properties.CassandraStoreProperties;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.service.DeadLetterOccurrenceService;
import gregor.service.DeliveryAttemptPersistenceService;
import org.apache.avro.SchemaParser;
import org.apache.avro.generic.GenericRecord;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.context.ConfigurableApplicationContext;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

class CassandraAuditIntegrationTests {

    @Test
    void overlappingAttemptsKeepOneWholeFirstAuditWithoutTtl() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID attemptId = UUID.randomUUID();
        UUID otherAttemptId = UUID.randomUUID();

        DeliveryAttempt first = DeliveryAttemptFixtures.attempt(attemptId.toString(), eventId.toString(), 3, new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, null));
        DeliveryAttempt second = DeliveryAttempt
                .newBuilder()
                .setAttemptId(otherAttemptId.toString())
                .setEventId(eventId.toString())
                .setTenantId(WebhookEnvelopeFixtures.TENANT_ID)
                .setEndpointId(WebhookEnvelopeFixtures.ENDPOINT_ID)
                .setEventType("other.event")
                .setAttemptNumber(3)
                .setOutcome(DeliveryOutcome.PERMANENT_FAILURE)
                .setHttpStatus(400)
                .setLatencyMs(42)
                .setAttemptedAt(Instant.parse("2026-01-01T12:00:01.234Z"))
                .setDetails(new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null))
                .setRetryCount(3)
                .setReplayCount(1)
                .setDeadLettered(false)
                .build();
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(cassandraTestRows.attemptCount(eventId.toString())).isZero();
            DeliveryAttemptPersistenceService service = applicationContext.getBean(DeliveryAttemptPersistenceService.class);
            overlap(() -> service.persist(first), () -> service.persist(second));

            Map<String, Object> retained = cassandraTestRows.attempts(eventId.toString(), "*").getFirst();
            Assertions.assertThat(retained).containsEntry("event_id", eventId).containsEntry("attempt_number", 3);
            if (Objects.equals(retained.get("attempt_id"), attemptId)) {
                Assertions.assertThat(retained)
                        .containsEntry("tenant_id", UUID.fromString(WebhookEnvelopeFixtures.TENANT_ID))
                        .containsEntry("endpoint_id", UUID.fromString(WebhookEnvelopeFixtures.ENDPOINT_ID))
                        .containsEntry("event_type", "delivery.test")
                        .containsEntry("outcome", "RETRYABLE_FAILURE")
                        .containsEntry("http_status", null)
                        .containsEntry("latency_ms", 25L)
                        .containsEntry("attempted_at", Instant.parse("2026-01-01T12:00:00.123Z"))
                        .containsEntry("details", Map.of("type", "TIMEOUT", "message", "Webhook request timed out."))
                        .containsEntry("retry_count", 2)
                        .containsEntry("replay_count", 1)
                        .containsEntry("generation_start_attempt_count", 2)
                        .containsEntry("dead_lettered", true);
            } else {
                Assertions.assertThat(retained)
                        .containsEntry("attempt_id", otherAttemptId)
                        .containsEntry("tenant_id", CassandraTestRows.TENANT_ID)
                        .containsEntry("endpoint_id", CassandraTestRows.ENDPOINT_ID)
                        .containsEntry("event_type", "other.event")
                        .containsEntry("outcome", "PERMANENT_FAILURE")
                        .containsEntry("http_status", 400)
                        .containsEntry("latency_ms", 42L)
                        .containsEntry("attempted_at", Instant.parse("2026-01-01T12:00:01.234Z"))
                        .containsEntry("details", Map.of("type", "HTTP_FAILURE"))
                        .containsEntry("retry_count", 3)
                        .containsEntry("replay_count", 1)
                        .containsEntry("generation_start_attempt_count", 0)
                        .containsEntry("dead_lettered", false);
            }
            for (DeliveryAttempt redelivery : List.of(first, second)) {
                service.persist(redelivery);
                Assertions.assertThat(cassandraTestRows.attempts(eventId.toString(), "*")).containsExactly(retained);
            }
            Row row = cassandraTestRows.query(
                    "SELECT TTL(attempt_id) AS ttl FROM " + cassandraTestRows.table("delivery_attempt") + " WHERE event_id = ? AND replay_count = 1 AND attempt_number = 3" + CassandraTestRows.FIXTURE_ATTEMPT_KEYS,
                    eventId
            ).getFirst();
            Assertions.assertThat(row.isNull("ttl")).isTrue();

            service.persist(DeliveryAttempt.newBuilder(first).setAttemptNumber(4).build());
            Assertions.assertThat(cassandraTestRows.attempts(eventId.toString(), "attempt_number")).containsExactly(Map.of("attempt_number", 3), Map.of("attempt_number", 4));
            Assertions.assertThat(columnTypes(applicationContext, "delivery_attempt"))
                    .containsOnlyKeys(
                            "attempt_id",
                            "event_id",
                            "tenant_id",
                            "endpoint_id",
                            "event_type",
                            "attempt_number",
                            "outcome",
                            "http_status",
                            "latency_ms",
                            "attempted_at",
                            "details",
                            "retry_count",
                            "replay_count",
                            "dead_lettered",
                            "generation_start_attempt_count"
                    )
                    .containsEntry("attempt_id", "uuid")
                    .containsEntry("attempted_at", "timestamp")
                    .containsEntry("details", "frozen<map<text, text>>");
        }
    }

    @Test
    void isolatesAttemptsAndOccurrencesByTenantEndpointAndGeneration() throws Exception {
        UUID eventId = UUID.randomUUID();
        UUID otherTenantId = UUID.randomUUID();
        UUID otherEndpointId = UUID.randomUUID();
        DeliveryKey firstKey = CassandraTestRows.deliveryKey(eventId);
        DeliveryKey otherTenantKey = new DeliveryKey(otherTenantId, eventId, firstKey.endpointId());
        DeliveryKey otherEndpointKey = new DeliveryKey(firstKey.tenantId(), eventId, otherEndpointId);
        List<DeliveryKey> keys = List.of(firstKey, otherTenantKey, otherEndpointKey, firstKey);
        ReplayTestStore replayTestStore = new ReplayTestStore();
        try (replayTestStore; LiveReplayApplication application = new LiveReplayApplication("30d", Clock.systemUTC(), bean -> bean, replayTestStore.option())) {
            int writerSchemaId = DeadLetterTestRecords.registerCurrent();
            Instant recordTime = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            List<UUID> occurrenceIds = new ArrayList<>();
            for (int fixture = 0; fixture < keys.size(); fixture++) {
                DeliveryKey deliveryKey = keys.get(fixture);
                int generation = fixture == 3 ? 2 : 1;
                UUID attemptId = UUID.randomUUID();
                DeliveryAttempt candidate = DeliveryAttempt
                        .newBuilder(DeliveryAttemptFixtures.attempt(attemptId.toString(), eventId.toString(), 3, null))
                        .setTenantId(deliveryKey.tenantId().toString())
                        .setEndpointId(deliveryKey.endpointId().toString())
                        .setReplayCount(generation)
                        .build();
                DeliveryAttemptPersistenceService persistenceService = application.get(DeliveryAttemptPersistenceService.class);
                persistenceService.persist(candidate);
                persistenceService.persist(DeliveryAttempt.newBuilder(candidate).setAttemptId(UUID.randomUUID().toString()).setHttpStatus(502).build());
                Assertions.assertThat(application.rows().attempts(deliveryKey, "attempt_id, replay_count, attempt_number"))
                        .filteredOn(row -> Objects.equals(row.get("replay_count"), generation))
                        .containsExactly(Map.of("attempt_id", attemptId, "replay_count", generation, "attempt_number", 3));

                WebhookEvent webhookEvent = WebhookEvent
                        .newBuilder(WebhookEnvelopeFixtures.currentEvent(eventId.toString(), generation, null))
                        .setTenantId(deliveryKey.tenantId().toString())
                        .setEndpointId(deliveryKey.endpointId().toString())
                        .build();
                DeadLetterOccurrence occurrence = ReplayTestStore.persist(application, webhookEvent, recordTime, writerSchemaId);
                occurrenceIds.add(occurrence.occurrenceId());
                Assertions.assertThat(occurrence.deliveryKey()).isEqualTo(deliveryKey);
                Assertions.assertThat(occurrence.replayCount()).isEqualTo(generation);
                DeadLetterOccurrenceRepository repository = application.get(DeadLetterOccurrenceRepository.class);
                Assertions.assertThat(repository.findById(occurrence.occurrenceId())).contains(occurrence);
                Assertions.assertThat(repository.findLatestByDeliveryKey(deliveryKey)).contains(occurrence);
            }
            Assertions.assertThat(occurrenceIds).doesNotHaveDuplicates();
            DeadLetterOccurrenceRepository repository = application.get(DeadLetterOccurrenceRepository.class);
            Assertions.assertThat(repository.findByDeliveryKeyAndReplayCount(firstKey, 1)).contains(repository.findById(occurrenceIds.getFirst()).orElseThrow());
            Assertions.assertThat(repository.findLatestByDeliveryKey(otherTenantKey)).contains(repository.findById(occurrenceIds.get(1)).orElseThrow());
            Assertions.assertThat(repository.findLatestByDeliveryKey(otherEndpointKey)).contains(repository.findById(occurrenceIds.get(2)).orElseThrow());
        }
    }

    @Test
    void overlappingOccurrencesKeepOneWholeFirstWriteAndOnlyOneLocator() throws Exception {
        UUID eventId = UUID.randomUUID();
        Instant firstTime = Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(2);
        Instant secondTime = firstTime.plusMillis(1241);
        int firstWriterSchemaId = DeadLetterTestRecords.registerCurrent();
        String secondSchemaJson = WebhookEnvelopeFixtures.currentSchemaJsonWith("{\"name\":\"writerMarker\",\"type\":\"boolean\"}");
        int secondWriterSchemaId = DeadLetterTestRecords.register("gregor-it-overlap-" + eventId, secondSchemaJson, List.of());
        GenericRecord secondGenericRecord = WebhookEnvelopeFixtures.genericEvent(SchemaParser.parseSingle(secondSchemaJson), eventId.toString(), 0, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT);
        secondGenericRecord.put("writerMarker", true);
        byte[] firstDatumBytes = WebhookEnvelopeFixtures.writeDatum(DeadLetterTestRecords.terminalDatum(eventId.toString(), 0, null));
        byte[] secondDatumBytes = WebhookEnvelopeFixtures.writeDatum(secondGenericRecord);
        byte[] firstValueBytes = WebhookEnvelopeFixtures.frame(firstWriterSchemaId, firstDatumBytes);
        byte[] secondValueBytes = WebhookEnvelopeFixtures.frame(secondWriterSchemaId, secondDatumBytes);
        DeadLetterOccurrenceIds generator = new DeadLetterOccurrenceIds();
        List<UUID> candidateIds = List.of(generator.create(eventId), generator.create(eventId));
        try (
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start(
                        "30d",
                        Clock.systemUTC(),
                        bean -> {
                            if (bean instanceof DeadLetterOccurrenceIds deadLetterOccurrenceIds) {
                                DeadLetterOccurrenceIds spy = Mockito.spy(deadLetterOccurrenceIds);
                                Mockito.doReturn(candidateIds.get(0), candidateIds.get(1)).when(spy).create(eventId);
                                return spy;
                            }
                            return bean;
                        }
                )
        ) {
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).isEmpty();
            DeadLetterOccurrenceService service = applicationContext.getBean(DeadLetterOccurrenceService.class);
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            overlap(() -> service.persistKafkaRecord(firstValueBytes, firstTime.toEpochMilli()), () -> service.persistKafkaRecord(secondValueBytes, secondTime.toEpochMilli()));

            DeadLetterOccurrence retained = repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0).orElseThrow();
            Assertions.assertThat(retained.occurrenceId()).isNotEqualTo(eventId);
            Assertions.assertThat(retained.deliveryKey().eventId()).isEqualTo(eventId);
            Assertions.assertThat(retained.replayCount()).isZero();
            Assertions.assertThat(retained.replayCountersValid()).isTrue();
            if (Objects.equals(retained.deadLetteredAt(), firstTime)) {
                Assertions.assertThat(retained.storedWebhookEnvelope()).isEqualTo(new StoredWebhookEnvelope(firstWriterSchemaId, firstDatumBytes));
                Assertions.assertThat(retained.expiresAt()).isEqualTo(firstTime.plusSeconds(2_592_000));
            } else {
                Assertions.assertThat(retained.deadLetteredAt()).isEqualTo(secondTime);
                Assertions.assertThat(retained.storedWebhookEnvelope()).isEqualTo(new StoredWebhookEnvelope(secondWriterSchemaId, secondDatumBytes));
                Assertions.assertThat(retained.expiresAt()).isEqualTo(secondTime.plusSeconds(2_592_000));
            }
            service.persistKafkaRecord(firstValueBytes, firstTime.toEpochMilli());
            Assertions.assertThat(repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0)).contains(retained);
            service.persistKafkaRecord(secondValueBytes, secondTime.toEpochMilli());
            Assertions.assertThat(repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0)).contains(retained);
            Assertions.assertThat(repository.findById(retained.occurrenceId())).contains(retained);
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).hasSize(1);
            Assertions.assertThat(candidateIds).contains(retained.occurrenceId());
            UUID losingId = candidateIds.stream().filter(candidateId -> !Objects.equals(candidateId, retained.occurrenceId())).findFirst().orElseThrow();
            Assertions.assertThat(cassandraTestRows.locatorRows(losingId)).isEmpty();
            Assertions.assertThat(cassandraTestRows.locatorRows(retained.occurrenceId())).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("target_event_id")).isEqualTo(eventId);
                Assertions.assertThat(row.getInt("target_replay_count")).isZero();
            });
            Assertions.assertThat(columnTypes(applicationContext, "dead_letter_occurrence")).containsOnlyKeys(
                    "bucket",
                    "row_kind",
                    "row_id",
                    "replay_count",
                    "occurrence_id",
                    "key_tenant_id",
                    "key_endpoint_id",
                    "target_tenant_id",
                    "target_event_id",
                    "target_endpoint_id",
                    "target_replay_count",
                    "writer_schema_id",
                    "datum_bytes",
                    "dead_lettered_at",
                    "expires_epoch_second",
                    "expires_nano",
                    "delivery_attempt_count",
                    "replay_datum_size",
                    "replay_counters_valid",
                    "replay_command_id",
                    "command_replay_count",
                    "pending_state",
                    "published_at"
            );
        }
    }

    @Test
    void doesNotReturnAnOccurrenceForAStaleLocatorToTheSameLogicalKey() throws Exception {
        UUID eventId = UUID.randomUUID();
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(DeadLetterTestRecords.terminalDatum(eventId.toString(), 0, null));
        byte[] valueBytes = WebhookEnvelopeFixtures.frame(DeadLetterTestRecords.registerCurrent(), datumBytes);
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            applicationContext.getBean(DeadLetterOccurrenceService.class).persistKafkaRecord(valueBytes, Instant.now().toEpochMilli());
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence occurrence = repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0).orElseThrow();
            UUID staleId = new DeadLetterOccurrenceIds().create(eventId);
            Assertions.assertThat(staleId).isNotEqualTo(occurrence.occurrenceId());
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            cassandraTestRows.insertLocator(staleId, eventId, 0, 60);

            Assertions.assertThat(cassandraTestRows.locatorRows(staleId)).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("target_event_id")).isEqualTo(eventId);
                Assertions.assertThat(row.getInt("target_replay_count")).isZero();
            });
            Assertions.assertThat(repository.findById(staleId)).isEmpty();
            Assertions.assertThat(repository.findById(occurrence.occurrenceId())).contains(occurrence);
        }
    }

    @Test
    void treatsAMissingCanonicalRowAsEmptyButRejectsMalformedLocatorTargets() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            UUID eventId = UUID.randomUUID();
            UUID occurrenceId = new DeadLetterOccurrenceIds().create(eventId);
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            Assertions.assertThat(repository.findById(occurrenceId)).isEmpty();
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            int bucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
            cassandraTestRows.insertLocator(occurrenceId, eventId, 0, 60);

            Assertions.assertThat(repository.findById(occurrenceId)).isEmpty();
            Assertions.assertThat(repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0)).isEmpty();
            Assertions.assertThat(repository.findLatestByDeliveryKey(CassandraTestRows.deliveryKey(eventId))).isEmpty();

            UUID foreignEventId = UUID.randomUUID();
            while (DeadLetterOccurrenceIds.bucketForEvent(foreignEventId) == bucket) {
                foreignEventId = UUID.randomUUID();
            }
            cassandraTestRows.insertLocator(occurrenceId, foreignEventId, 0, 60);
            assertSafeLookupFailure(() -> repository.findById(occurrenceId));
            cassandraTestRows.insertLocator(occurrenceId, occurrenceId, 0, 60);
            assertSafeLookupFailure(() -> repository.findById(occurrenceId));
            cassandraTestRows.insertLocator(occurrenceId, eventId, -1, 60);
            assertSafeLookupFailure(() -> repository.findById(occurrenceId));
            cassandraTestRows.insertLocator(occurrenceId, eventId, null, 60);
            assertSafeLookupFailure(() -> repository.findById(occurrenceId));
            cassandraTestRows.insertLocator(occurrenceId, null, 0, 60);
            assertSafeLookupFailure(() -> repository.findById(occurrenceId));
        }
    }

    @Test
    void redactsDriverErrorsFromOccurrenceLookups() {
        try (
                ConfigurableApplicationContext applicationContext = LiveTestApplication.start(
                        "30d",
                        Clock.systemUTC(),
                        bean -> {
                            if (!(bean instanceof CqlSession cqlSession)) {
                                return bean;
                            }
                            CqlSession faultingSession = Mockito.spy(cqlSession);
                            DriverTimeoutException exception = new DriverTimeoutException("private lookup detail");
                            exception.addSuppressed(new IllegalStateException("private bound value"));
                            Mockito.doThrow(exception).when(faultingSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isSelect(statement)), Mockito.any());
                            return faultingSession;
                        }
                )
        ) {
            UUID eventId = UUID.randomUUID();
            UUID occurrenceId = new DeadLetterOccurrenceIds().create(eventId);
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            assertSafeLookupFailure(() -> repository.findById(occurrenceId));
            assertSafeLookupFailure(() -> repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0));
            assertSafeLookupFailure(() -> repository.findLatestByDeliveryKey(CassandraTestRows.deliveryKey(eventId)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"writer_schema_id = 0", "expires_epoch_second = null", "expires_nano = null", "expires_nano = -1", "expires_nano = 1000000000", "expires_epoch_second = 9223372036854775807"})
    void reportsCorruptCanonicalDataEvenWhenTheLocatorUuidDiffers(String mutation) throws Exception {
        UUID eventId = UUID.randomUUID();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(DeadLetterTestRecords.terminalDatum(eventId.toString(), 0, null));
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            applicationContext.getBean(DeadLetterOccurrenceService.class).persistKafkaRecord(WebhookEnvelopeFixtures.frame(writerSchemaId, datumBytes), Instant.now().toEpochMilli());
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence occurrence = repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0).orElseThrow();
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            UUID staleId = new DeadLetterOccurrenceIds().create(eventId);
            int bucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
            cassandraTestRows.insertLocator(staleId, eventId, 0, 60);
            Assertions.assertThat(repository.findById(staleId)).isEmpty();
            cassandraTestRows.query(
                    "UPDATE " + cassandraTestRows.table("dead_letter_occurrence") + " USING TTL 60 SET " + mutation + " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = 0" + CassandraTestRows.FIXTURE_OCCURRENCE_KEYS,
                    bucket,
                    eventId
            );

            assertSafeLookupFailure(() -> repository.findById(staleId));
            assertSafeLookupFailure(() -> repository.findById(occurrence.occurrenceId()));
            assertSafeLookupFailure(() -> repository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0));
            assertSafeLookupFailure(() -> repository.findLatestByDeliveryKey(CassandraTestRows.deliveryKey(eventId)));
        }
    }

    private static void assertSafeLookupFailure(Runnable lookup) {
        Assertions.assertThatThrownBy(lookup::run)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("Dead-letter occurrence lookup failed")
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }

    private static Map<String, String> columnTypes(ConfigurableApplicationContext applicationContext, String table) {
        String keyspace = applicationContext.getBean(CassandraStoreProperties.class).keyspace();
        return LiveTestApplication
                .rows(applicationContext)
                .query("SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?", keyspace, table)
                .stream()
                .collect(Collectors.toMap(row -> row.getString("column_name"), row -> row.getString("type")));
    }

    private static void overlap(Runnable first, Runnable second) throws Exception {
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = List.of(executorService.submit(gated(first, ready, start)), executorService.submit(gated(second, ready, start)));
            try {
                Assertions.assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            } finally {
                start.countDown();
            }
            for (Future<?> future : futures) {
                future.get(20, TimeUnit.SECONDS);
            }
        }
    }

    private static Runnable gated(Runnable write, CountDownLatch ready, CountDownLatch start) {
        return () -> {
            ready.countDown();
            try {
                Assertions.assertThat(start.await(10, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted before concurrent write", exception);
            }
            write.run();
        };
    }
}
