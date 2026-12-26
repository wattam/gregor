package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import gregor.repository.EndpointHealthRepository;
import gregor.service.AutomaticLifecycleService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.JsonNode;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

class EndpointAutomaticDisablementIntegrationTests {

    private static final Instant FIRST_ATTEMPTED_AT = LiveEndpointHealthApplication.FIRST_ATTEMPTED_AT;
    private static final Instant FIFTH_ATTEMPTED_AT = Instant.parse("2026-01-01T12:00:04Z");
    private static final String REASON = "Sustained failure: 5 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-01T12:00:04Z.";
    private static final String COUNTER_NAME = "gregor.endpoint.lifecycle.transitions";
    private static final String ENABLED = "--gregor.webhook.automatic-disablement.enabled=true";
    private static final String FAILURE_THRESHOLD = "--gregor.webhook.automatic-disablement.failure-threshold=";
    private static final String FAILURE_PERIOD = "--gregor.webhook.automatic-disablement.failure-period=4s";

    private final AtomicReference<Instant> currentInstantReference = new AtomicReference<>(Instant.parse("2026-01-01T12:00:10.123456789Z"));
    private final Clock clock = Mockito.mock(Clock.class);

    @BeforeEach
    void useTheControlledTime() {
        Mockito.when(this.clock.instant()).thenAnswer(_ -> this.currentInstantReference.get());
    }

    @Test
    void storesOneSystemTransitionForRepeatedTriggersAndKeepsItAcrossARestart() {
        EndpointHealthKey endpointHealthKey = newKey();
        try (ReplayTestStore replayTestStore = new ReplayTestStore()) {
            JsonNode inspectionJsonNode;
            List<Map<String, Object>> lifecycleRows;
            try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(UnaryOperator.identity(), 5, replayTestStore.option())) {
                UUID fifthEventId = UUID.randomUUID();
                liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFF", FIRST_ATTEMPTED_AT);
                Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).isEmpty();

                liveEndpointLifecycleApplication.health().project(endpointHealthKey, fifthEventId, false, FIFTH_ATTEMPTED_AT);

                lifecycleRows = liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey);
                Assertions.assertThat(lifecycleRows).singleElement().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("revision", 1L).containsEntry("from_state", "ENABLED").containsEntry("to_state", "AUTOMATICALLY_DISABLED").containsEntry("actor", "gregor").containsEntry("actor_type", "SYSTEM").containsEntry("reason", REASON).containsEntry("transitioned_at", Instant.parse("2026-01-01T12:00:10.123Z")).containsEntry("ttl", null));

                liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FF", FIFTH_ATTEMPTED_AT.plusSeconds(1));
                liveEndpointLifecycleApplication.health().project(endpointHealthKey, fifthEventId, false, FIFTH_ATTEMPTED_AT);
                Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).isEqualTo(lifecycleRows);
                Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(1.0D);

                inspectionJsonNode = inspect(liveEndpointLifecycleApplication, endpointHealthKey);
                Assertions.assertThat(inspectionJsonNode.get("state").asString()).isEqualTo("AUTOMATICALLY_DISABLED");
                Assertions.assertThat(inspectionJsonNode.get("latestTransition").get("actorType").asString()).isEqualTo("SYSTEM");
                Assertions.assertThat(inspectionJsonNode.get("latestTransition").get("reason").asString()).isEqualTo(REASON);
            }

            try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(UnaryOperator.identity(), 5, replayTestStore.option())) {
                Assertions.assertThat(inspect(liveEndpointLifecycleApplication, endpointHealthKey)).isEqualTo(inspectionJsonNode);
                Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).isEqualTo(lifecycleRows);
            }
        }
    }

    @Test
    void concurrentEvaluationsStoreAndRecordOneTransition() throws Exception {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(UnaryOperator.identity(), 5)) {
            EndpointHealthKey endpointHealthKey = newKey();
            Assertions.assertThat(liveEndpointLifecycleApplication.get(EndpointHealthRepository.class).insertIfAbsent(EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.UNHEALTHY, FIRST_ATTEMPTED_AT.plusSeconds(240), 5, 0, EndpointHealthFixtures.signals("FFFFF")))).isTrue();
            Runnable evaluationRunnable = () -> liveEndpointLifecycleApplication.get(AutomaticLifecycleService.class).evaluate(endpointHealthKey);

            ConcurrentWrites.overlap(evaluationRunnable, evaluationRunnable, evaluationRunnable, evaluationRunnable);

            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).singleElement().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("revision", 1L).containsEntry("to_state", "AUTOMATICALLY_DISABLED"));
            Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(1.0D);
        }
    }

    // The interceptor runs the operator command after the automatic decision and before its write.
    @Test
    void keepsAManualDisablementThatWinsTheRace() {
        AtomicReference<Runnable> beforeWriteRunnableAtomicReference = new AtomicReference<>();
        Answer<Object> operatorFirstAnswer = runBeforeCall(beforeWriteRunnableAtomicReference);
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(bean -> intercept(bean, CassandraTestRows::isLifecycleWrite, operatorFirstAnswer), 5)) {
            EndpointHealthKey endpointHealthKey = newKey();
            beforeWriteRunnableAtomicReference.set(() -> Assertions.assertThat(liveEndpointLifecycleApplication.disable(endpointHealthKey, 0L, "alice").getStatus()).isEqualTo(200));

            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFFFF", FIRST_ATTEMPTED_AT);

            Assertions.assertThat(beforeWriteRunnableAtomicReference.get()).as("the operator command ran").isNull();
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).singleElement().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("to_state", "MANUALLY_DISABLED").containsEntry("actor_type", "OPERATOR"));
            Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(1.0D);
        }
    }

    // The interceptor runs the automatic evaluation after the operator command reads revision 0 and before its write.
    @Test
    void rejectsAnOperatorCommandThatLosesTheRace() {
        AtomicReference<Runnable> beforeWriteRunnableAtomicReference = new AtomicReference<>();
        Answer<Object> evaluationFirstAnswer = runBeforeCall(beforeWriteRunnableAtomicReference);
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(bean -> intercept(bean, CassandraTestRows::isLifecycleWrite, evaluationFirstAnswer), 5)) {
            EndpointHealthKey endpointHealthKey = newKey();
            Assertions.assertThat(liveEndpointLifecycleApplication.get(EndpointHealthRepository.class).insertIfAbsent(EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.UNHEALTHY, FIRST_ATTEMPTED_AT.plusSeconds(240), 5, 0, EndpointHealthFixtures.signals("FFFFF")))).isTrue();
            beforeWriteRunnableAtomicReference.set(() -> liveEndpointLifecycleApplication.get(AutomaticLifecycleService.class).evaluate(endpointHealthKey));

            Assertions.assertThat(liveEndpointLifecycleApplication.disable(endpointHealthKey, 0L, "alice").getStatus()).isEqualTo(409);

            Assertions.assertThat(beforeWriteRunnableAtomicReference.get()).as("the automatic evaluation ran").isNull();
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).singleElement().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("revision", 1L).containsEntry("to_state", "AUTOMATICALLY_DISABLED").containsEntry("actor_type", "SYSTEM"));
            Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(1.0D);
        }
    }

    // The interceptor applies the write, optionally lets an operator supersede it, and then loses the result.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recordsAnAppliedTransitionWithALostResultOnce(boolean superseded) {
        AtomicReference<Runnable> beforeLossRunnableAtomicReference = new AtomicReference<>();
        Answer<Object> lostResultAnswer = invocationOnMock -> {
            Runnable beforeLossRunnable = beforeLossRunnableAtomicReference.getAndSet(null);
            Object resultSet = invocationOnMock.callRealMethod();
            if (Objects.isNull(beforeLossRunnable)) {
                return resultSet;
            }
            beforeLossRunnable.run();
            throw new DriverTimeoutException("private driver detail");
        };
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(bean -> intercept(bean, CassandraTestRows::isLifecycleWrite, lostResultAnswer), 5)) {
            EndpointHealthKey endpointHealthKey = newKey();
            beforeLossRunnableAtomicReference.set(() -> {
                if (superseded) {
                    Assertions.assertThat(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "alice").getStatus()).isEqualTo(200);
                }
            });

            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);

            Assertions.assertThat(beforeLossRunnableAtomicReference.get()).as("the write result was lost").isNull();
            Assertions.assertThat(toStates(liveEndpointLifecycleApplication, endpointHealthKey)).isEqualTo(superseded ? List.<Object>of("AUTOMATICALLY_DISABLED", "RECOVERING") : List.<Object>of("AUTOMATICALLY_DISABLED"));
            Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(superseded ? 2.0D : 1.0D);
        }
    }

    // The failed lifecycle read stands for a crash after the breaker step.
    @Test
    void redeliveryCompletesATransitionMissedAfterTheBreakerStep() {
        AtomicBoolean failReads = new AtomicBoolean();
        Answer<Object> failedReadAnswer = invocationOnMock -> {
            if (failReads.get()) {
                throw new DriverTimeoutException("private driver detail");
            }
            return invocationOnMock.callRealMethod();
        };
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(bean -> intercept(bean, CassandraTestRows::isLifecycleSelect, failedReadAnswer), 5)) {
            EndpointHealthKey endpointHealthKey = newKey();
            UUID fifthEventId = UUID.randomUUID();
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFF", FIRST_ATTEMPTED_AT);
            failReads.set(true);
            Assertions.assertThatThrownBy(() -> liveEndpointLifecycleApplication.health().project(endpointHealthKey, fifthEventId, false, FIFTH_ATTEMPTED_AT)).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Endpoint lifecycle read failed").hasNoCause();
            // Fixture reads use the intercepted session too.
            failReads.set(false);
            Map<String, Object> healthRow = liveEndpointLifecycleApplication.rows().healthRow(endpointHealthKey);
            Map<String, Object> circuitBreakerRow = liveEndpointLifecycleApplication.rows().circuitBreakerRow(endpointHealthKey);
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).isEmpty();

            liveEndpointLifecycleApplication.health().project(endpointHealthKey, fifthEventId, false, FIFTH_ATTEMPTED_AT);

            Assertions.assertThat(toStates(liveEndpointLifecycleApplication, endpointHealthKey)).containsExactly("AUTOMATICALLY_DISABLED");
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().healthRow(endpointHealthKey)).isEqualTo(healthRow);
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().circuitBreakerRow(endpointHealthKey)).isEqualTo(circuitBreakerRow);
        }
    }

    // The breaker opens at the fifth failure. Each later failure is a probe at the end of a cooldown.
    @Test
    void failedProbesDisableAnEndpointAndTransitionsLeaveTheBreakerRowUnchanged() {
        AtomicReference<EndpointHealthKey> observedEndpointHealthKeyReference = new AtomicReference<>();
        AtomicReference<Map<String, Object>> breakerRowBeforeTransitionReference = new AtomicReference<>();
        AtomicReference<CassandraTestRows> cassandraTestRowsReference = new AtomicReference<>();
        Answer<Object> observedWriteAnswer = invocationOnMock -> {
            breakerRowBeforeTransitionReference.set(cassandraTestRowsReference.get().circuitBreakerRow(observedEndpointHealthKeyReference.get()));
            return invocationOnMock.callRealMethod();
        };
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(bean -> intercept(bean, CassandraTestRows::isLifecycleWrite, observedWriteAnswer), 7)) {
            EndpointHealthKey endpointHealthKey = newKey();
            CassandraTestRows cassandraTestRows = liveEndpointLifecycleApplication.rows();
            observedEndpointHealthKeyReference.set(endpointHealthKey);
            cassandraTestRowsReference.set(cassandraTestRows);
            this.currentInstantReference.set(Instant.parse("2026-01-01T12:02:10Z"));
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);
            Assertions.assertThat(cassandraTestRows.circuitBreakerRow(endpointHealthKey)).containsEntry("state", "OPEN").containsEntry("open_until", Instant.parse("2026-01-01T12:01:04Z"));

            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "F", Instant.parse("2026-01-01T12:01:04Z"));
            Assertions.assertThat(cassandraTestRows.lifecycleRows(endpointHealthKey)).isEmpty();
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "F", Instant.parse("2026-01-01T12:02:04Z"));

            Assertions.assertThat(cassandraTestRows.lifecycleRows(endpointHealthKey)).singleElement().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("reason", "Sustained failure: 7 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-01T12:02:04Z."));
            Assertions.assertThat(cassandraTestRows.circuitBreakerRow(endpointHealthKey)).isEqualTo(breakerRowBeforeTransitionReference.get()).containsEntry("state", "OPEN").containsEntry("open_until", Instant.parse("2026-01-01T12:03:04Z"));

            cassandraTestRows.mutateCircuitBreaker(endpointHealthKey, "probe_claims = [{event_id: 'probe', replay_count: 0, attempt_number: 1, claim_token: 00000000-0000-0000-0000-000000000001, expires_at: '2026-01-01T12:04:04.000Z'}]");
            Map<String, Object> claimedBreakerRow = cassandraTestRows.circuitBreakerRow(endpointHealthKey);
            Assertions.assertThat(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "alice").getStatus()).isEqualTo(200);
            Assertions.assertThat(cassandraTestRows.circuitBreakerRow(endpointHealthKey)).isEqualTo(claimedBreakerRow);

            // The first success closes the breaker. The third one confirms recovery, and the claim is still stored.
            this.currentInstantReference.set(Instant.parse("2026-01-01T12:03:10Z"));
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "SSS", Instant.parse("2026-01-01T12:03:04Z"));
            Assertions.assertThat(toStates(liveEndpointLifecycleApplication, endpointHealthKey)).containsExactly("AUTOMATICALLY_DISABLED", "RECOVERING", "ENABLED");
            Assertions.assertThat(cassandraTestRows.circuitBreakerRow(endpointHealthKey)).isEqualTo(breakerRowBeforeTransitionReference.get()).containsEntry("state", "CLOSED").containsEntry("probe_claims", claimedBreakerRow.get("probe_claims"));
        }
    }

    @Test
    void confirmsRecoveryAfterThreeSuccessesAndDisablesAgainAfterANewFullPeriod() {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = this.start(UnaryOperator.identity(), 5)) {
            EndpointHealthKey endpointHealthKey = newKey();
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);
            this.currentInstantReference.set(Instant.parse("2026-01-01T12:00:20Z"));
            Assertions.assertThat(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "alice").getStatus()).isEqualTo(200);
            Assertions.assertThat(inspect(liveEndpointLifecycleApplication, endpointHealthKey).get("state").asString()).isEqualTo("RECOVERING");

            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FSSFSS", Instant.parse("2026-01-01T12:00:21Z"));
            Assertions.assertThat(toStates(liveEndpointLifecycleApplication, endpointHealthKey)).containsExactly("AUTOMATICALLY_DISABLED", "RECOVERING");

            this.currentInstantReference.set(Instant.parse("2026-01-01T12:00:30Z"));
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "S", Instant.parse("2026-01-01T12:00:27Z"));
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).hasSize(3).last().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("revision", 3L).containsEntry("from_state", "RECOVERING").containsEntry("to_state", "ENABLED").containsEntry("actor_type", "SYSTEM").containsEntry("reason", "Recovery confirmed: 3 consecutive successes").containsEntry("transitioned_at", Instant.parse("2026-01-01T12:00:30Z")));

            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFF", Instant.parse("2026-01-01T12:00:31Z"));
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).hasSize(3);
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "F", Instant.parse("2026-01-01T12:00:35Z"));
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).hasSize(4).last().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("revision", 4L).containsEntry("from_state", "ENABLED").containsEntry("to_state", "AUTOMATICALLY_DISABLED").containsEntry("reason", "Sustained failure: 5 consecutive retained failures. Failure period: 2026-01-01T12:00:31Z to 2026-01-01T12:00:35Z."));
        }
    }

    private LiveEndpointLifecycleApplication start(UnaryOperator<Object> decorateBean, int failureThreshold, String... overrides) {
        String[] arguments = Stream.concat(Stream.of(ENABLED, FAILURE_THRESHOLD + failureThreshold, FAILURE_PERIOD), Stream.of(overrides)).toArray(String[]::new);
        return new LiveEndpointLifecycleApplication(this.clock, decorateBean, arguments);
    }

    // Runs the pending action once, before the intercepted call.
    private static Answer<Object> runBeforeCall(AtomicReference<Runnable> beforeCallRunnableAtomicReference) {
        return invocationOnMock -> {
            Runnable beforeCallRunnable = beforeCallRunnableAtomicReference.getAndSet(null);
            if (Objects.nonNull(beforeCallRunnable)) {
                beforeCallRunnable.run();
            }
            return invocationOnMock.callRealMethod();
        };
    }

    private static Object intercept(Object bean, Predicate<Statement<?>> statementPredicate, Answer<Object> answer) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession observedCqlSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(answer).when(observedCqlSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && statementPredicate.test(statement)), Mockito.any());
        return observedCqlSession;
    }

    private static JsonNode inspect(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication, EndpointHealthKey endpointHealthKey) {
        MockHttpServletResponse mockHttpServletResponse = liveEndpointLifecycleApplication.inspect(endpointHealthKey);
        Assertions.assertThat(mockHttpServletResponse.getStatus()).isEqualTo(200);
        return liveEndpointLifecycleApplication.read(mockHttpServletResponse);
    }

    private static List<Object> toStates(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication, EndpointHealthKey endpointHealthKey) {
        return liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey).stream().map(lifecycleColumnValues -> lifecycleColumnValues.get("to_state")).toList();
    }

    private static double transitionCount(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication) {
        return liveEndpointLifecycleApplication.get(MeterRegistry.class).find(COUNTER_NAME).counters().stream().mapToDouble(Counter::count).sum();
    }

    private static EndpointHealthKey newKey() {
        return new EndpointHealthKey(UUID.randomUUID(), UUID.randomUUID());
    }
}
