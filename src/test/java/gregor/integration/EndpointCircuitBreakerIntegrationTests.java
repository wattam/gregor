package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import gregor.entity.EndpointProbeClaim;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointHealthRepository;
import gregor.service.EndpointCircuitBreakerService;
import io.micrometer.core.instrument.MeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

class EndpointCircuitBreakerIntegrationTests {

    // Projected attempts are one second apart, so the fifth failure opens the breaker at 12:00:04.
    private static final Instant FIRST_ATTEMPTED_AT = LiveEndpointHealthApplication.FIRST_ATTEMPTED_AT;
    private static final Instant OPENED_AT = Instant.parse("2026-01-01T12:00:04Z");
    private static final Instant OPEN_UNTIL = Instant.parse("2026-01-01T12:01:04Z");
    private static final String FIRST_TOKEN = "00000000-0000-0000-0000-000000000001";
    private static final String SECOND_TOKEN = "00000000-0000-0000-0000-000000000002";

    @Test
    void readsBackOpenAndClosedRowsWithoutInactiveTimestampsOrTtl() {
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean)) {
            EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = application.get(EndpointCircuitBreakerRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            EndpointCircuitBreaker openEndpointCircuitBreaker = open(endpointHealthKey, 1L);
            EndpointCircuitBreaker closedEndpointCircuitBreaker = EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 2L, OPEN_UNTIL);
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).isEmpty();

            Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(openEndpointCircuitBreaker)).isTrue();
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).contains(openEndpointCircuitBreaker);
            Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey))
                    .containsEntry("revision", 1L)
                    .containsEntry("state", "OPEN")
                    .containsEntry("opened_at", OPENED_AT)
                    .containsEntry("open_until", OPEN_UNTIL)
                    .containsEntry("closed_at", null)
                    .containsEntry("ttl", null);

            Assertions.assertThat(endpointCircuitBreakerRepository.replace(closedEndpointCircuitBreaker, 1L)).isTrue();
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).contains(closedEndpointCircuitBreaker);
            Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey))
                    .containsEntry("revision", 2L)
                    .containsEntry("state", "CLOSED")
                    .containsEntry("opened_at", null)
                    .containsEntry("open_until", null)
                    .containsEntry("closed_at", OPEN_UNTIL)
                    .containsEntry("ttl", null);
        }
    }

    // The claims differ from each other in one part of the logical attempt. One is blank and one is expired.
    @Test
    void readsBackProbeClaimsOnOpenAndClosedRowsAndTreatsANullColumnAsNoClaims() {
        List<EndpointProbeClaim> endpointProbeClaims = List.of(
                new EndpointProbeClaim("not-a-uuid", 0, 1, UUID.fromString(FIRST_TOKEN), Instant.parse("2026-01-01T12:02:04.123Z")),
                new EndpointProbeClaim("not-a-uuid", 2, 1, UUID.fromString(SECOND_TOKEN), Instant.parse("2026-01-01T12:02:04.124Z")),
                new EndpointProbeClaim("not-a-uuid", 2, 7, UUID.fromString("00000000-0000-0000-0000-000000000003"), Instant.parse("2025-01-01T00:00:00Z")),
                new EndpointProbeClaim("", 0, 1, UUID.fromString("00000000-0000-0000-0000-000000000004"), Instant.parse("2026-01-01T12:02:04Z"))
        );
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean)) {
            EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = application.get(EndpointCircuitBreakerRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            EndpointCircuitBreaker openEndpointCircuitBreaker = open(endpointHealthKey, 1L).withProbeClaims(endpointProbeClaims);
            EndpointCircuitBreaker closedEndpointCircuitBreaker = EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 2L, OPEN_UNTIL).withProbeClaims(endpointProbeClaims.reversed());

            Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(openEndpointCircuitBreaker)).isTrue();
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).contains(openEndpointCircuitBreaker);
            Assertions.assertThat(endpointCircuitBreakerRepository.findCurrentByKey(endpointHealthKey)).contains(openEndpointCircuitBreaker);

            Assertions.assertThat(endpointCircuitBreakerRepository.replace(closedEndpointCircuitBreaker, 1L)).isTrue();
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).contains(closedEndpointCircuitBreaker);
            Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey)).containsEntry("ttl", null);

            application.rows().mutateCircuitBreaker(endpointHealthKey, "probe_claims = null");
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).contains(EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 2L, OPEN_UNTIL));
        }
    }

    @Test
    void readsAndWritesConditionallyWithTheRequiredRequestPolicies() {
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = application.get(EndpointCircuitBreakerRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(open(endpointHealthKey, 1L))).isTrue();
            Assertions.assertThat(endpointCircuitBreakerRepository.replace(open(endpointHealthKey, 2L), 1L)).isTrue();
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).contains(open(endpointHealthKey, 2L));
            Assertions.assertThat(endpointCircuitBreakerRepository.findCurrentByKey(endpointHealthKey)).contains(open(endpointHealthKey, 2L));

            List<Statement<?>> statements = CassandraTestRows.observedStatements(application.get(CqlSession.class));
            Assertions.assertThat(statements.stream().filter(CassandraTestRows::isCircuitBreakerWrite).toList()).hasSize(2).allSatisfy(statement -> {
                Assertions.assertThat(statement.getConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_QUORUM);
                Assertions.assertThat(statement.getSerialConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_SERIAL);
                Assertions.assertThat(statement.isIdempotent()).isFalse();
                Assertions.assertThat(statement.isTracing()).isFalse();
            });
            List<Statement<?>> selectStatements = statements.stream().filter(CassandraTestRows::isCircuitBreakerSelect).toList();
            Assertions.assertThat(selectStatements).<Object>extracting(Statement::getConsistencyLevel).containsExactly(DefaultConsistencyLevel.LOCAL_SERIAL, DefaultConsistencyLevel.LOCAL_QUORUM);
            Assertions.assertThat(selectStatements).allSatisfy(statement -> {
                Assertions.assertThat(statement.isIdempotent()).isFalse();
                Assertions.assertThat(statement.isTracing()).isFalse();
            });
        }
    }

    @Test
    void rejectsWritesForAnExistingRowAStaleRevisionAndAnAbsentRow() {
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean)) {
            EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = application.get(EndpointCircuitBreakerRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(open(endpointHealthKey, 5L))).isTrue();
            Map<String, Object> storedRow = application.rows().circuitBreakerRow(endpointHealthKey);

            Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(open(endpointHealthKey, 1L))).isFalse();
            Assertions.assertThat(endpointCircuitBreakerRepository.replace(EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 5L, OPEN_UNTIL), 4L)).isFalse();
            Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey)).isEqualTo(storedRow);

            EndpointHealthKey absentEndpointHealthKey = newKey();
            Assertions.assertThat(endpointCircuitBreakerRepository.replace(open(absentEndpointHealthKey, 2L), 1L)).isFalse();
            Assertions.assertThat(application.rows().circuitBreakerRows(absentEndpointHealthKey)).isEmpty();
        }
    }

    @Test
    void createsTheRowOnlyAtTheFirstOpeningAndIsolatesTenantsAndEndpoints() {
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean)) {
            EndpointHealthKey endpointHealthKey = newKey();
            List<EndpointHealthKey> otherEndpointHealthKeys = List.of(new EndpointHealthKey(UUID.randomUUID(), endpointHealthKey.endpointId()), new EndpointHealthKey(endpointHealthKey.tenantId(), UUID.randomUUID()));
            otherEndpointHealthKeys.forEach(otherEndpointHealthKey -> application.project(otherEndpointHealthKey, "FFFF", FIRST_ATTEMPTED_AT));
            application.project(endpointHealthKey, "FFFF", FIRST_ATTEMPTED_AT);
            Assertions.assertThat(application.rows().circuitBreakerRows(endpointHealthKey)).isEmpty();

            application.project(endpointHealthKey, "F", OPENED_AT);

            Assertions.assertThat(findBreaker(application, endpointHealthKey)).isEqualTo(open(endpointHealthKey, 1L));
            for (EndpointHealthKey otherEndpointHealthKey : otherEndpointHealthKeys) {
                Assertions.assertThat(application.rows().circuitBreakerRows(otherEndpointHealthKey)).isEmpty();
            }
        }
    }

    @Test
    void concurrentFirstOpeningsStoreAndRecordOneTransition() throws Exception {
        CountDownLatch readsReached = new CountDownLatch(2);
        // Holds each of the first two reads until both have completed, so both writers start without a row.
        Answer<Object> gatedRead = invocation -> {
            Object resultSet = invocation.callRealMethod();
            readsReached.countDown();
            Assertions.assertThat(readsReached.await(10, TimeUnit.SECONDS)).as("both evaluations read the breaker").isTrue();
            return resultSet;
        };
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> intercept(bean, CassandraTestRows::isCircuitBreakerSelect, gatedRead))) {
            EndpointHealthKey endpointHealthKey = newKey();
            storeFailingHealth(application, endpointHealthKey);
            EndpointCircuitBreakerService endpointCircuitBreakerService = application.get(EndpointCircuitBreakerService.class);

            ConcurrentWrites.overlap(() -> endpointCircuitBreakerService.evaluate(endpointHealthKey), () -> endpointCircuitBreakerService.evaluate(endpointHealthKey));

            Assertions.assertThat(findBreaker(application, endpointHealthKey)).isEqualTo(open(endpointHealthKey, 1L));
            Assertions.assertThat(breakerWrites(application)).isEqualTo(2L);
            Assertions.assertThat(application.get(MeterRegistry.class).get("gregor.endpoint.circuit.breaker.transitions").tags("from", "CLOSED", "to", "OPEN").counter().count()).isEqualTo(1.0D);
        }
    }

    @Test
    void aWorkerWithAnOlderViewCannotOverwriteANewerDecision() {
        AtomicReference<Runnable> newerDecision = new AtomicReference<>();
        // Completes the newer decision after the older worker has read both records and before its write.
        Answer<Object> overtakenWrite = invocation -> {
            Runnable runnable = newerDecision.getAndSet(null);
            if (Objects.nonNull(runnable)) {
                runnable.run();
            }
            return invocation.callRealMethod();
        };
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> intercept(bean, CassandraTestRows::isCircuitBreakerWrite, overtakenWrite))) {
            EndpointHealthKey endpointHealthKey = newKey();
            application.project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);
            newerDecision.set(() -> application.project(endpointHealthKey, "S", OPEN_UNTIL.plusSeconds(1)));

            application.project(endpointHealthKey, "F", OPEN_UNTIL.plusSeconds(6));

            Assertions.assertThat(newerDecision.get()).as("the newer decision ran").isNull();
            Assertions.assertThat(findBreaker(application, endpointHealthKey)).isEqualTo(EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 2L, OPEN_UNTIL.plusSeconds(1)));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void resolvesAnAppliedWriteWithALostResultWithoutASecondChange(boolean rowExists) {
        AtomicBoolean loseResult = new AtomicBoolean();
        Answer<Object> lostResult = invocation -> {
            Object resultSet = invocation.callRealMethod();
            if (loseResult.compareAndSet(true, false)) {
                throw new DriverTimeoutException("private driver detail");
            }
            return resultSet;
        };
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> intercept(bean, CassandraTestRows::isCircuitBreakerWrite, lostResult))) {
            EndpointHealthKey endpointHealthKey = newKey();
            application.project(endpointHealthKey, rowExists ? "FFFFF" : "FFFF", FIRST_ATTEMPTED_AT);

            loseResult.set(true);
            application.project(endpointHealthKey, rowExists ? "S" : "F", rowExists ? OPEN_UNTIL : OPENED_AT);

            Assertions.assertThat(loseResult.get()).as("the write result was lost").isFalse();
            Assertions.assertThat(findBreaker(application, endpointHealthKey)).isEqualTo(rowExists ? EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 2L, OPEN_UNTIL) : open(endpointHealthKey, 1L));
            Assertions.assertThat(breakerWrites(application)).isEqualTo(rowExists ? 2L : 1L);
        }
    }

    // Health stores the redelivered signal already and drops the expired signal.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anAttemptThatLeavesHealthUnchangedCompletesAMissingBreakerUpdate(boolean expiredSignal) {
        AtomicBoolean failWrites = new AtomicBoolean(true);
        Answer<Object> failedWrite = invocation -> {
            if (failWrites.get()) {
                throw new DriverTimeoutException("private driver detail");
            }
            return invocation.callRealMethod();
        };
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> intercept(bean, CassandraTestRows::isCircuitBreakerWrite, failedWrite))) {
            EndpointHealthKey endpointHealthKey = newKey();
            UUID fifthEventId = UUID.randomUUID();
            application.project(endpointHealthKey, "FFFF", FIRST_ATTEMPTED_AT);
            assertNotConfirmed("breaker write failure", () -> application.project(endpointHealthKey, fifthEventId, false, OPENED_AT));
            Assertions.assertThat(application.rows().circuitBreakerRows(endpointHealthKey)).isEmpty();
            Map<String, Object> healthRow = application.rows().healthRow(endpointHealthKey);
            Assertions.assertThat(healthRow).containsEntry("consecutive_failures", 5);

            failWrites.set(false);
            if (expiredSignal) {
                application.project(endpointHealthKey, UUID.randomUUID(), true, OPENED_AT.minus(Duration.ofHours(24)).minusMillis(1));
            } else {
                application.project(endpointHealthKey, fifthEventId, false, OPENED_AT);
            }

            Assertions.assertThat(application.rows().healthRow(endpointHealthKey)).isEqualTo(healthRow);
            Assertions.assertThat(findBreaker(application, endpointHealthKey)).isEqualTo(open(endpointHealthKey, 1L));
        }
    }

    // One application start serves every mutation. Each mutation uses its own endpoint.
    @Test
    void failsForEveryInvalidRowWithoutChangingIt() {
        List<String> mutations = List.of(
                "revision = null",
                "revision = 0",
                "revision = -1",
                "state = null",
                "state = 'UNKNOWN'",
                "state = 'HALF_OPEN'",
                "state = 'CLOSED'",
                "opened_at = null",
                "open_until = null",
                "open_until = '2026-01-01T12:00:04.000Z'",
                "open_until = '2026-01-01T12:00:03.999Z'",
                probeClaims(probeClaim("null", "0", "1", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'")),
                probeClaims(probeClaim("'first'", "null", "1", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'")),
                probeClaims(probeClaim("'first'", "0", "null", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'")),
                probeClaims(probeClaim("'first'", "0", "1", "null", "'2026-01-01T12:02:04.000Z'")),
                probeClaims(probeClaim("'first'", "0", "1", FIRST_TOKEN, "null")),
                probeClaims(probeClaim("'first'", "-1", "1", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'")),
                probeClaims(probeClaim("'first'", "0", "0", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'")),
                probeClaims(probeClaim("'first'", "0", "1", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'"), probeClaim("'second'", "0", "1", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'")),
                probeClaims(probeClaim("'first'", "0", "1", FIRST_TOKEN, "'2026-01-01T12:02:04.000Z'"), probeClaim("'first'", "0", "1", SECOND_TOKEN, "'2026-01-01T12:02:04.000Z'"))
        );
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean)) {
            EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = application.get(EndpointCircuitBreakerRepository.class);
            for (String mutation : mutations) {
                EndpointHealthKey endpointHealthKey = newKey();
                Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(open(endpointHealthKey, 1L))).isTrue();
                application.rows().mutateCircuitBreaker(endpointHealthKey, mutation);
                Map<String, Object> invalidRow = application.rows().circuitBreakerRow(endpointHealthKey);

                assertNotConfirmed(mutation, () -> endpointCircuitBreakerRepository.findByKey(endpointHealthKey));
                Assertions.assertThatThrownBy(() -> endpointCircuitBreakerRepository.findCurrentByKey(endpointHealthKey))
                        .as(mutation)
                        .isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessage("Endpoint circuit breaker read failed")
                        .hasNoCause();
                assertNotConfirmed(mutation, () -> application.project(endpointHealthKey, "S", OPEN_UNTIL));
                Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey)).as(mutation).isEqualTo(invalidRow);
            }
        }
    }

    @Test
    void acceptsAnOpenRowWithAnExtraClosingTimeAndClearsInactiveTimestampsOnClosing() {
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean)) {
            EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = application.get(EndpointCircuitBreakerRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            Assertions.assertThat(endpointCircuitBreakerRepository.insertIfAbsent(open(endpointHealthKey, 1L))).isTrue();
            application.rows().mutateCircuitBreaker(endpointHealthKey, "closed_at = '2026-01-01T12:00:00.000Z'");
            Assertions.assertThat(endpointCircuitBreakerRepository.findByKey(endpointHealthKey)).isPresent();

            application.project(endpointHealthKey, "S", OPEN_UNTIL);

            Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey))
                    .containsEntry("revision", 2L)
                    .containsEntry("state", "CLOSED")
                    .containsEntry("opened_at", null)
                    .containsEntry("open_until", null)
                    .containsEntry("closed_at", OPEN_UNTIL);
        }
    }

    @Test
    void keepsTheStoredCooldownDeadlineAfterARestartWithAnotherCooldown() {
        EndpointHealthKey endpointHealthKey = newKey();
        Map<String, Object> storedRow;
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean)) {
            application.project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);
            storedRow = application.rows().circuitBreakerRow(endpointHealthKey);
        }
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean, "--gregor.webhook.circuit-breaker.cooldown=10m")) {
            application.project(endpointHealthKey, "S", OPEN_UNTIL.minusMillis(1));
            Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey)).isEqualTo(storedRow).containsEntry("open_until", OPEN_UNTIL);

            application.project(endpointHealthKey, "S", OPEN_UNTIL);
            Assertions.assertThat(findBreaker(application, endpointHealthKey)).isEqualTo(EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 2L, OPEN_UNTIL));
        }
    }

    private static Object intercept(Object bean, Predicate<Statement<?>> statementPredicate, Answer<Object> answer) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession observedSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(answer).when(observedSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && statementPredicate.test(statement)), Mockito.any());
        return observedSession;
    }

    private static void storeFailingHealth(LiveEndpointHealthApplication application, EndpointHealthKey endpointHealthKey) {
        Instant firstAttemptedAt = OPENED_AT.minus(Duration.ofMinutes(4));
        boolean inserted = application
                .get(EndpointHealthRepository.class)
                .insertIfAbsent(EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.UNHEALTHY, OPENED_AT, 5, 0, EndpointHealthFixtures.signals("FFFFF", firstAttemptedAt)));
        Assertions.assertThat(inserted).isTrue();
    }

    private static EndpointCircuitBreaker findBreaker(LiveEndpointHealthApplication application, EndpointHealthKey endpointHealthKey) {
        return application.get(EndpointCircuitBreakerRepository.class).findByKey(endpointHealthKey).orElseThrow();
    }

    private static long breakerWrites(LiveEndpointHealthApplication application) {
        return CassandraTestRows.observedStatements(application.get(CqlSession.class)).stream().filter(CassandraTestRows::isCircuitBreakerWrite).count();
    }

    private static void assertNotConfirmed(String description, Runnable call) {
        Assertions.assertThatThrownBy(call::run)
                .as(description)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("Endpoint circuit breaker persistence not confirmed")
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }

    private static String probeClaims(String... probeClaimLiterals) {
        return "probe_claims = [" + String.join(", ", probeClaimLiterals) + "]";
    }

    private static String probeClaim(String eventId, String replayCount, String attemptNumber, String claimToken, String expiresAt) {
        return "{event_id: %s, replay_count: %s, attempt_number: %s, claim_token: %s, expires_at: %s}".formatted(eventId, replayCount, attemptNumber, claimToken, expiresAt);
    }

    private static EndpointCircuitBreaker open(EndpointHealthKey endpointHealthKey, long revision) {
        return EndpointCircuitBreakerFixtures.open(endpointHealthKey, revision, OPENED_AT, OPEN_UNTIL);
    }

    private static EndpointHealthKey newKey() {
        return new EndpointHealthKey(UUID.randomUUID(), UUID.randomUUID());
    }
}
