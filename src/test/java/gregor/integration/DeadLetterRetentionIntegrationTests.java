package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import gregor.avro.ConfluentWriterSchemaResolver;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.service.DeadLetterOccurrenceService;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;
import org.springframework.context.ConfigurableApplicationContext;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

class DeadLetterRetentionIntegrationTests {

    private static final Instant RECORD_TIME = Instant.parse("2026-01-01T12:00:00.123Z");

    @ParameterizedTest
    @CsvSource({
            "false, 30d, 2026-01-31T12:00:00.122Z, 2026-01-31T12:00:00.123Z",
            "true, 30d, 2026-01-31T12:00:00.122Z, 2026-01-31T12:00:00.123Z",
            "false, PT0.0015S, 2026-01-01T12:00:00.124499999Z, 2026-01-01T12:00:00.124500Z",
            "true, PT0.0015S, 2026-01-01T12:00:00.124499999Z, 2026-01-01T12:00:00.124500Z"
    })
    void filtersEveryLookupAtTheExactStoredDeadlineInBothReplayStates(boolean replayAccepted, String retention, Instant beforeExpiry, Instant expiresAt) throws Exception {
        AtomicReference<Instant> now = new AtomicReference<>(RECORD_TIME.minusSeconds(60));
        UUID eventId = UUID.randomUUID();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start(retention, clock(now), bean -> bean)) {
            persist(applicationContext, eventId, 7, RECORD_TIME, writerSchemaId);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            if (replayAccepted) {
                markReplayAccepted(cassandraTestRows, eventId, 7);
            }

            now.set(beforeExpiry);
            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence occurrence = repository.findByEventIdAndReplayCount(eventId, 7).orElseThrow();
            UUID occurrenceId = occurrence.occurrenceId();
            Assertions.assertThat(occurrence.expiresAt()).isEqualTo(expiresAt);
            Assertions.assertThat(occurrence.deadLetteredAt()).isEqualTo(RECORD_TIME);
            Assertions.assertThat(occurrence.replayAccepted()).isEqualTo(replayAccepted);
            Assertions.assertThat(repository.findById(occurrenceId)).contains(occurrence);
            Assertions.assertThat(repository.findFirstByEventIdOrderByReplayCountDesc(eventId)).contains(occurrence);

            for (Instant expiredTime : List.of(expiresAt, expiresAt.plusNanos(1))) {
                now.set(expiredTime);
                Assertions.assertThat(repository.findById(occurrenceId)).isEmpty();
                Assertions.assertThat(repository.findByEventIdAndReplayCount(eventId, 7)).isEmpty();
                Assertions.assertThat(repository.findFirstByEventIdOrderByReplayCountDesc(eventId)).isEmpty();
            }
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("occurrence_id")).isEqualTo(occurrenceId);
                Assertions.assertThat(row.getInt("ttl")).isPositive();
            });
            Assertions.assertThat(cassandraTestRows.locatorRows(occurrenceId)).singleElement().satisfies(row -> Assertions.assertThat(row.getInt("ttl")).isPositive());
            Assertions.assertThatIllegalArgumentException().isThrownBy(() -> repository.findById(null)).withMessage("The given id must not be null");
        }
    }

    @ParameterizedTest
    @CsvSource({"true, true, 0", "true, false, 2", "false, true, 4", "false, false, 0"})
    void latestFollowsGenerationAndFallsBackAcrossPagesWhileTheHighestStillHasTtl(boolean insertHighFirst, boolean highestReplayAccepted, int lowestGenerationOffsetSeconds) throws Exception {
        AtomicReference<Instant> now = new AtomicReference<>(RECORD_TIME.plusSeconds(1));
        UUID eventId = UUID.randomUUID();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", clock(now), bean -> bean, "--spring.cassandra.request.page-size=1")) {
            for (int generation : insertHighFirst ? List.of(4, 2, 0) : List.of(0, 2, 4)) {
                Instant deadLetteredAt = switch (generation) {
                    case 4 -> RECORD_TIME.plusSeconds(1);
                    case 2 -> RECORD_TIME.plusSeconds(3);
                    default -> RECORD_TIME.plusSeconds(lowestGenerationOffsetSeconds);
                };
                persist(applicationContext, eventId, generation, deadLetteredAt, writerSchemaId);
            }
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            markReplayAccepted(cassandraTestRows, eventId, highestReplayAccepted ? 4 : 0);

            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            DeadLetterOccurrence latest = repository.findFirstByEventIdOrderByReplayCountDesc(eventId).orElseThrow();
            Assertions.assertThat(latest.replayCount()).isEqualTo(4);
            Assertions.assertThat(latest.replayAccepted()).isEqualTo(highestReplayAccepted);
            now.set(Instant.parse("2026-01-31T12:00:01.123Z"));
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId)).extracting(row -> row.getInt("replay_count")).containsExactly(4, 2, 0);
            Assertions.assertThat(repository.findById(latest.occurrenceId())).isEmpty();
            Assertions.assertThat(repository.findFirstByEventIdOrderByReplayCountDesc(eventId)).get().extracting(DeadLetterOccurrence::replayCount).isEqualTo(2);

            persist(applicationContext, eventId, 4, now.get(), writerSchemaId);
            Assertions.assertThat(repository.findByEventIdAndReplayCount(eventId, 4)).isEmpty();
            Row existingFirstWrite = cassandraTestRows.canonicalRows(eventId).getFirst();
            Assertions.assertThat(existingFirstWrite.getUuid("occurrence_id")).isEqualTo(latest.occurrenceId());
            Assertions.assertThat(existingFirstWrite.getInstant("dead_lettered_at")).isEqualTo(RECORD_TIME.plusSeconds(1));
        }
    }

    @Test
    void changedRetentionAndNewTimestampDoNotRewriteTheRetainedRowsOrRefreshTheirTtl() throws Exception {
        UUID eventId = UUID.randomUUID();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        Clock clock = Clock.fixed(RECORD_TIME.plusSeconds(10), ZoneOffset.UTC);
        DeadLetterOccurrence first;
        int firstCanonicalTtl;
        int firstLocatorTtl;
        long firstWriteTime;
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", clock, bean -> bean)) {
            persist(applicationContext, eventId, 0, RECORD_TIME, writerSchemaId);
            first = applicationContext.getBean(DeadLetterOccurrenceRepository.class).findByEventIdAndReplayCount(eventId, 0).orElseThrow();
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            firstCanonicalTtl = cassandraTestRows.canonicalRows(eventId).getFirst().getInt("ttl");
            firstLocatorTtl = cassandraTestRows.locatorRows(first.occurrenceId()).getFirst().getInt("ttl");
            firstWriteTime = writerWriteTime(cassandraTestRows, eventId);
            Assertions.assertThat(firstCanonicalTtl).isPositive();
            Assertions.assertThat(firstLocatorTtl).isPositive();
        }
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("60d", clock, bean -> bean)) {
            persist(applicationContext, eventId, 0, RECORD_TIME.plusSeconds(9), writerSchemaId);

            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            Assertions.assertThat(repository.findByEventIdAndReplayCount(eventId, 0)).contains(first);
            Assertions.assertThat(repository.findById(first.occurrenceId())).contains(first);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(cassandraTestRows.canonicalRows(eventId).getFirst().getInt("ttl")).isPositive().isLessThanOrEqualTo(firstCanonicalTtl);
            Assertions.assertThat(cassandraTestRows.locatorRows(first.occurrenceId()).getFirst().getInt("ttl")).isPositive().isLessThanOrEqualTo(firstLocatorTtl);
            Assertions.assertThat(writerWriteTime(cassandraTestRows, eventId)).isEqualTo(firstWriteTime);
        }
    }

    @Test
    void expiresBothRowsWithoutGregorAndAllowsOnlyANewerPublicationToReestablishTheGeneration() throws Exception {
        UUID eventId = UUID.randomUUID();
        int writerSchemaId = DeadLetterTestRecords.registerCurrent();
        Instant deadLetteredAt;
        UUID firstOccurrenceId;
        String table;
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("8s")) {
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            cassandraTestRows.canonicalRows(eventId);
            applicationContext.getBean(ConfluentWriterSchemaResolver.class).resolve(writerSchemaId);
            deadLetteredAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            persist(applicationContext, eventId, 3, deadLetteredAt, writerSchemaId);
            List<Row> canonicalRows = cassandraTestRows.canonicalRows(eventId);
            Assertions.assertThat(canonicalRows).hasSize(1);
            firstOccurrenceId = canonicalRows.getFirst().getUuid("occurrence_id");
            Assertions.assertThat(canonicalRows.getFirst().getInt("ttl")).isPositive();
            Assertions.assertThat(cassandraTestRows.locatorRows(firstOccurrenceId)).singleElement().satisfies(row -> {
                Assertions.assertThat(row.getUuid("event_id")).isEqualTo(eventId);
                Assertions.assertThat(row.getInt("target_replay_count")).isEqualTo(3);
                Assertions.assertThat(row.getInt("ttl")).isPositive();
            });
            table = cassandraTestRows.table("dead_letter_occurrence");
        }

        try (CqlSession cqlSession = LiveTestApplication.directSession()) {
            awaitPhysicalExpiry(cqlSession, table, eventId, firstOccurrenceId);
        }

        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("8s")) {
            persist(applicationContext, eventId, 3, deadLetteredAt, writerSchemaId);
            Assertions.assertThat(LiveTestApplication.rows(applicationContext).canonicalRows(eventId)).isEmpty();
            Instant newerTimestamp = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            persist(applicationContext, eventId, 3, newerTimestamp, writerSchemaId);

            DeadLetterOccurrenceRepository repository = applicationContext.getBean(DeadLetterOccurrenceRepository.class);
            Assertions.assertThat(repository.findByEventIdAndReplayCount(eventId, 3)).get().satisfies(occurrence -> {
                Assertions.assertThat(occurrence.deadLetteredAt()).isEqualTo(newerTimestamp);
                Assertions.assertThat(occurrence.expiresAt()).isEqualTo(newerTimestamp.plusSeconds(8));
                Assertions.assertThat(occurrence.occurrenceId()).isNotEqualTo(firstOccurrenceId);
            });
            Assertions.assertThat(repository.findById(firstOccurrenceId)).isEmpty();
        }
    }

    private static void markReplayAccepted(CassandraTestRows cassandraTestRows, UUID eventId, int generation) {
        cassandraTestRows.query(
                "UPDATE " + cassandraTestRows.table("dead_letter_occurrence") + " USING TTL 60 SET replay_accepted = true WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = ?",
                DeadLetterOccurrenceIds.bucketForEvent(eventId),
                eventId,
                generation
        );
    }

    private static long writerWriteTime(CassandraTestRows cassandraTestRows, UUID eventId) {
        return cassandraTestRows.query(
                "SELECT writetime(writer_schema_id) AS written_at FROM " + cassandraTestRows.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = 0",
                DeadLetterOccurrenceIds.bucketForEvent(eventId),
                eventId
        ).getFirst().getLong("written_at");
    }

    private static void persist(ConfigurableApplicationContext applicationContext, UUID eventId, int generation, Instant deadLetteredAt, int writerSchemaId) throws Exception {
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(DeadLetterTestRecords.terminalDatum(eventId.toString(), generation, null));
        applicationContext.getBean(DeadLetterOccurrenceService.class).persistKafkaRecord(WebhookEnvelopeFixtures.frame(writerSchemaId, datumBytes), deadLetteredAt.toEpochMilli());
    }

    private static void awaitPhysicalExpiry(CqlSession cqlSession, String table, UUID eventId, UUID occurrenceId) throws InterruptedException {
        SimpleStatement canonical = SimpleStatement.newInstance(
                "SELECT occurrence_id FROM " + table + " WHERE bucket = ? AND row_kind = 0 AND row_id = ? AND replay_count = 3",
                DeadLetterOccurrenceIds.bucketForEvent(eventId),
                eventId
        ).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM);
        SimpleStatement locator = SimpleStatement.newInstance(
                "SELECT event_id FROM " + table + " WHERE bucket = ? AND row_kind = 1 AND row_id = ? AND replay_count = -1",
                DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId),
                occurrenceId
        ).setConsistencyLevel(DefaultConsistencyLevel.LOCAL_QUORUM);
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            if (cqlSession.execute(canonical).all().isEmpty() && cqlSession.execute(locator).all().isEmpty()) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Both occurrence rows did not expire for " + eventId);
    }

    private static Clock clock(AtomicReference<Instant> now) {
        Clock clock = Mockito.mock(Clock.class);
        Mockito.when(clock.instant()).thenAnswer(_ -> now.get());
        return clock;
    }
}
