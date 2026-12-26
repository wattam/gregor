package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import gregor.repository.EndpointLifecycleRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.JsonNode;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;

class EndpointLifecycleIntegrationTests {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-01-01T12:00:00.123456789Z"), ZoneOffset.UTC);
    private static final Instant TRANSITIONED_AT = Instant.parse("2026-01-01T12:00:00.123Z");
    private static final String COUNTER_NAME = "gregor.endpoint.lifecycle.transitions";

    @Test
    void readsBackEveryStoredFieldAndKeepsTheFirstRowOfARevision() {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean)) {
            EndpointLifecycleRepository endpointLifecycleRepository = liveEndpointLifecycleApplication.get(EndpointLifecycleRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            EndpointLifecycleTransition firstEndpointLifecycleTransition = new EndpointLifecycleTransition(endpointHealthKey, 1L, UUID.randomUUID(), EndpointLifecycleState.ENABLED, EndpointLifecycleState.AUTOMATICALLY_DISABLED, "system", EndpointLifecycleActorType.SYSTEM, "Wartung für 🚀", TRANSITIONED_AT);
            EndpointLifecycleTransition secondEndpointLifecycleTransition = EndpointLifecycleTransitionFixtures.transition(endpointHealthKey, 2L, UUID.randomUUID(), EndpointLifecycleState.AUTOMATICALLY_DISABLED, EndpointLifecycleState.RECOVERING);
            Assertions.assertThat(endpointLifecycleRepository.findLatest(endpointHealthKey)).isEmpty();

            Assertions.assertThat(endpointLifecycleRepository.insertIfAbsent(firstEndpointLifecycleTransition)).isTrue();
            Assertions.assertThat(endpointLifecycleRepository.findLatest(endpointHealthKey)).contains(firstEndpointLifecycleTransition);
            Assertions.assertThat(endpointLifecycleRepository.insertIfAbsent(secondEndpointLifecycleTransition)).isTrue();
            Assertions.assertThat(endpointLifecycleRepository.insertIfAbsent(EndpointLifecycleTransitionFixtures.transition(endpointHealthKey, 1L, UUID.randomUUID(), EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED))).isFalse();

            Assertions.assertThat(endpointLifecycleRepository.findLatest(endpointHealthKey)).contains(secondEndpointLifecycleTransition);
            Assertions.assertThat(endpointLifecycleRepository.findByRevision(endpointHealthKey, 1L)).contains(firstEndpointLifecycleTransition);
            Assertions.assertThat(endpointLifecycleRepository.findByRevision(endpointHealthKey, 3L)).isEmpty();
        }
    }

    @Test
    void readsTheHighestRevisionForDeliveryWithTheRequiredRequestPolicies() {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            EndpointLifecycleRepository endpointLifecycleRepository = liveEndpointLifecycleApplication.get(EndpointLifecycleRepository.class);
            EndpointHealthKey endpointHealthKey = storeDisabled(liveEndpointLifecycleApplication, 1L);
            EndpointLifecycleTransition endpointLifecycleTransition = EndpointLifecycleTransitionFixtures.transition(endpointHealthKey, 2L, UUID.randomUUID(), EndpointLifecycleState.MANUALLY_DISABLED, EndpointLifecycleState.ENABLED);
            store(liveEndpointLifecycleApplication, endpointLifecycleTransition);

            Assertions.assertThat(endpointLifecycleRepository.findCurrent(newKey())).isEmpty();
            Assertions.assertThat(endpointLifecycleRepository.findCurrent(endpointHealthKey)).contains(endpointLifecycleTransition);
            Assertions.assertThat(endpointLifecycleRepository.findLatest(endpointHealthKey)).contains(endpointLifecycleTransition);
            Assertions.assertThat(endpointLifecycleRepository.findByRevision(endpointHealthKey, 2L)).contains(endpointLifecycleTransition);

            List<Statement<?>> selectStatements = CassandraTestRows.observedStatements(liveEndpointLifecycleApplication.get(CqlSession.class)).stream().filter(CassandraTestRows::isLifecycleSelect).toList();
            Assertions.assertThat(selectStatements).<Object>extracting(Statement::getConsistencyLevel).containsExactly(DefaultConsistencyLevel.LOCAL_QUORUM, DefaultConsistencyLevel.LOCAL_QUORUM, DefaultConsistencyLevel.LOCAL_SERIAL, DefaultConsistencyLevel.LOCAL_SERIAL);
            Assertions.assertThat(selectStatements).allSatisfy(statement -> {
                Assertions.assertThat(statement.isIdempotent()).isFalse();
                Assertions.assertThat(statement.isTracing()).isFalse();
            });
        }
    }

    @Test
    void keepsOneCompleteAuditEntryForEachAppliedTransition() {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean)) {
            EndpointHealthKey endpointHealthKey = newKey();

            Assertions.assertThat(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 0L, "alice").getStatus()).isEqualTo(200);
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).isEmpty();
            JsonNode disabledJsonNode = readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.disable(endpointHealthKey, 0L, "alice"));
            Assertions.assertThat(liveEndpointLifecycleApplication.disable(endpointHealthKey, 0L, "alice").getStatus()).isEqualTo(409);
            Assertions.assertThat(readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.disable(endpointHealthKey, 1L, "bob"))).isEqualTo(disabledJsonNode);
            Assertions.assertThat(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "bob").getStatus()).isEqualTo(200);
            Assertions.assertThat(liveEndpointLifecycleApplication.disable(endpointHealthKey, 2L, "carol").getStatus()).isEqualTo(200);

            List<Map<String, Object>> lifecycleRows = liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey);
            Assertions.assertThat(lifecycleRows).hasSize(3).allSatisfy(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("actor_type", "OPERATOR").containsEntry("reason", "Receiver maintenance").containsEntry("transitioned_at", TRANSITIONED_AT).containsEntry("ttl", null));
            Assertions.assertThat(lifecycleRows).extracting(lifecycleColumnValues -> lifecycleColumnValues.get("revision"), lifecycleColumnValues -> lifecycleColumnValues.get("from_state"), lifecycleColumnValues -> lifecycleColumnValues.get("to_state"), lifecycleColumnValues -> lifecycleColumnValues.get("actor")).containsExactly(Assertions.tuple(1L, "ENABLED", "MANUALLY_DISABLED", "alice"), Assertions.tuple(2L, "MANUALLY_DISABLED", "ENABLED", "bob"), Assertions.tuple(3L, "ENABLED", "MANUALLY_DISABLED", "carol"));
            Assertions.assertThat(lifecycleRows).extracting(lifecycleColumnValues -> lifecycleColumnValues.get("transition_id")).doesNotContainNull().doesNotHaveDuplicates();
            assertTransition(readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.inspect(endpointHealthKey)), lifecycleRows.getLast());
            Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(3.0D);
        }
    }

    @Test
    void appliesExactlyOneOfTwoConcurrentConflictingCommands() throws Exception {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean)) {
            EndpointHealthKey endpointHealthKey = newKey();
            store(liveEndpointLifecycleApplication, EndpointLifecycleTransitionFixtures.transition(endpointHealthKey, 1L, UUID.randomUUID(), EndpointLifecycleState.ENABLED, EndpointLifecycleState.AUTOMATICALLY_DISABLED));
            Queue<MockHttpServletResponse> mockHttpServletResponses = new ConcurrentLinkedQueue<>();

            ConcurrentWrites.overlap(() -> mockHttpServletResponses.add(liveEndpointLifecycleApplication.disable(endpointHealthKey, 1L, "alice")), () -> mockHttpServletResponses.add(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "bob")));

            Assertions.assertThat(mockHttpServletResponses).extracting(MockHttpServletResponse::getStatus).containsExactlyInAnyOrder(200, 409);
            MockHttpServletResponse appliedMockHttpServletResponse = mockHttpServletResponses.stream().filter(mockHttpServletResponse -> mockHttpServletResponse.getStatus() == 200).findFirst().orElseThrow();
            List<Map<String, Object>> lifecycleRows = liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey);
            Assertions.assertThat(lifecycleRows).hasSize(2);
            assertTransition(liveEndpointLifecycleApplication.read(appliedMockHttpServletResponse), lifecycleRows.getLast());
            Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(1.0D);
        }
    }

    // The interceptor applies the write, optionally lets another command supersede it, and then loses the result.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void confirmsAnAppliedTransitionWithALostResult(boolean superseded) {
        AtomicReference<Runnable> beforeLossRunnableAtomicReference = new AtomicReference<>();
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> loseWriteResult(bean, beforeLossRunnableAtomicReference))) {
            EndpointHealthKey endpointHealthKey = newKey();
            beforeLossRunnableAtomicReference.set(() -> {
                if (superseded) {
                    Assertions.assertThat(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "bob").getStatus()).isEqualTo(200);
                }
            });

            JsonNode jsonNode = readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.disable(endpointHealthKey, 0L, "alice"));

            Assertions.assertThat(beforeLossRunnableAtomicReference.get()).as("the write result was lost").isNull();
            Assertions.assertThat(jsonNode.get("state").asString()).isEqualTo("MANUALLY_DISABLED");
            Assertions.assertThat(jsonNode.get("revision").asLong()).isEqualTo(1L);
            List<Map<String, Object>> lifecycleRows = liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey);
            Assertions.assertThat(lifecycleRows).hasSize(superseded ? 2 : 1);
            assertTransition(jsonNode, lifecycleRows.getFirst());
            Assertions.assertThat(readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.inspect(endpointHealthKey)).get("state").asString()).isEqualTo(superseded ? "ENABLED" : "MANUALLY_DISABLED");
            Assertions.assertThat(transitionCount(liveEndpointLifecycleApplication)).isEqualTo(superseded ? 2.0D : 1.0D);
        }
    }

    // One application start serves every invalid record. Each record uses its own endpoint.
    @Test
    void failsEveryOperationForAnInvalidRecordWithoutChangingIt() {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean)) {
            for (String mutation : List.of("from_state = 'UNKNOWN'", "to_state = 'UNKNOWN'", "actor_type = 'UNKNOWN'", "transition_id = null", "from_state = null", "to_state = null", "actor = null", "actor_type = null", "reason = null", "transitioned_at = null")) {
                EndpointHealthKey endpointHealthKey = storeDisabled(liveEndpointLifecycleApplication, 1L);
                liveEndpointLifecycleApplication.rows().mutateLifecycle(endpointHealthKey, 1L, mutation);
                assertUnavailable(liveEndpointLifecycleApplication, endpointHealthKey, 1L, mutation);
            }
            for (long revision : List.of(0L, -1L)) {
                assertUnavailable(liveEndpointLifecycleApplication, storeDisabled(liveEndpointLifecycleApplication, revision), 0L, "revision " + revision);
            }
        }
    }

    @Test
    void movesAnAutomaticallyDisabledEndpointToRecovering() {
        try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean)) {
            EndpointHealthKey endpointHealthKey = newKey();
            store(liveEndpointLifecycleApplication, EndpointLifecycleTransitionFixtures.transition(endpointHealthKey, 1L, UUID.randomUUID(), EndpointLifecycleState.ENABLED, EndpointLifecycleState.AUTOMATICALLY_DISABLED));

            JsonNode jsonNode = readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "alice"));

            Assertions.assertThat(jsonNode.get("state").asString()).isEqualTo("RECOVERING");
            Assertions.assertThat(jsonNode.get("revision").asLong()).isEqualTo(2L);
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).hasSize(2).last().satisfies(lifecycleColumnValues -> Assertions.assertThat(lifecycleColumnValues).containsEntry("from_state", "AUTOMATICALLY_DISABLED").containsEntry("to_state", "RECOVERING"));
        }
    }

    @Test
    void keepsStateAndAuditEntriesAcrossARestart() {
        EndpointHealthKey endpointHealthKey = newKey();
        try (ReplayTestStore replayTestStore = new ReplayTestStore()) {
            JsonNode inspectionJsonNode;
            List<Map<String, Object>> lifecycleRows;
            try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean, replayTestStore.option())) {
                Assertions.assertThat(liveEndpointLifecycleApplication.disable(endpointHealthKey, 0L, "alice").getStatus()).isEqualTo(200);
                inspectionJsonNode = readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.inspect(endpointHealthKey));
                lifecycleRows = liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey);
                Assertions.assertThat(lifecycleRows).hasSize(1);
            }

            try (LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean, replayTestStore.option())) {
                Assertions.assertThat(readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.inspect(endpointHealthKey))).isEqualTo(inspectionJsonNode);
                Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).isEqualTo(lifecycleRows);

                Assertions.assertThat(readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.reEnable(endpointHealthKey, 1L, "bob")).get("revision").asLong()).isEqualTo(2L);
                Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).hasSize(2).first().isEqualTo(lifecycleRows.getFirst());
            }
        }
    }

    @Test
    void keepsLifecycleStateWhenHealthIsInvalidOrCleared() {
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); LiveEndpointLifecycleApplication liveEndpointLifecycleApplication = new LiveEndpointLifecycleApplication(CLOCK, bean -> bean, replayTestStore.option())) {
            EndpointHealthKey endpointHealthKey = newKey();
            liveEndpointLifecycleApplication.health().project(endpointHealthKey, "FFFFF", LiveEndpointHealthApplication.FIRST_ATTEMPTED_AT);
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().circuitBreakerRows(endpointHealthKey)).hasSize(1);
            Assertions.assertThat(liveEndpointLifecycleApplication.disable(endpointHealthKey, 0L, "alice").getStatus()).isEqualTo(200);
            List<Map<String, Object>> lifecycleRows = liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey);
            assertInspection(liveEndpointLifecycleApplication, endpointHealthKey, lifecycleRows.getFirst(), "AVAILABLE", 5);

            liveEndpointLifecycleApplication.rows().mutateHealth(endpointHealthKey, "state = 'UNKNOWN'");
            assertInspection(liveEndpointLifecycleApplication, endpointHealthKey, lifecycleRows.getFirst(), "UNAVAILABLE", 0);

            replayTestStore.truncate("endpoint_health");
            replayTestStore.truncate("endpoint_circuit_breaker");
            assertInspection(liveEndpointLifecycleApplication, endpointHealthKey, lifecycleRows.getFirst(), "NO_RECORD", 0);
            Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).isEqualTo(lifecycleRows);
        }
    }

    private static Object loseWriteResult(Object bean, AtomicReference<Runnable> beforeLossRunnableAtomicReference) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession observedCqlSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(invocationOnMock -> {
            Runnable beforeLossRunnable = beforeLossRunnableAtomicReference.getAndSet(null);
            Object resultSet = invocationOnMock.callRealMethod();
            if (Objects.isNull(beforeLossRunnable)) {
                return resultSet;
            }
            beforeLossRunnable.run();
            throw new DriverTimeoutException("private driver detail");
        }).when(observedCqlSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isLifecycleWrite(statement)), Mockito.any());
        return observedCqlSession;
    }

    private static EndpointHealthKey storeDisabled(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication, long revision) {
        EndpointHealthKey endpointHealthKey = newKey();
        store(liveEndpointLifecycleApplication, EndpointLifecycleTransitionFixtures.transition(endpointHealthKey, revision, UUID.randomUUID(), EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED));
        return endpointHealthKey;
    }

    private static void store(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication, EndpointLifecycleTransition endpointLifecycleTransition) {
        Assertions.assertThat(liveEndpointLifecycleApplication.get(EndpointLifecycleRepository.class).insertIfAbsent(endpointLifecycleTransition)).isTrue();
    }

    private static double transitionCount(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication) {
        return liveEndpointLifecycleApplication.get(MeterRegistry.class).find(COUNTER_NAME).counters().stream().mapToDouble(counter -> counter.count()).sum();
    }

    private static JsonNode readSuccess(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication, MockHttpServletResponse mockHttpServletResponse) {
        Assertions.assertThat(mockHttpServletResponse.getStatus()).isEqualTo(200);
        return liveEndpointLifecycleApplication.read(mockHttpServletResponse);
    }

    private static void assertUnavailable(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication, EndpointHealthKey endpointHealthKey, long expectedRevision, String description) {
        List<Map<String, Object>> invalidRows = liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey);
        Assertions.assertThat(invalidRows).as(description).hasSize(1);

        Assertions.assertThatThrownBy(() -> liveEndpointLifecycleApplication.get(EndpointLifecycleRepository.class).findCurrent(endpointHealthKey)).as(description).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Endpoint lifecycle read failed").hasNoCause();
        Assertions.assertThat(liveEndpointLifecycleApplication.inspect(endpointHealthKey).getStatus()).as(description).isEqualTo(503);
        Assertions.assertThat(liveEndpointLifecycleApplication.disable(endpointHealthKey, expectedRevision, "alice").getStatus()).as(description).isEqualTo(503);
        Assertions.assertThat(liveEndpointLifecycleApplication.reEnable(endpointHealthKey, expectedRevision, "alice").getStatus()).as(description).isEqualTo(503);

        Assertions.assertThat(liveEndpointLifecycleApplication.rows().lifecycleRows(endpointHealthKey)).as(description).isEqualTo(invalidRows);
    }

    private static void assertInspection(LiveEndpointLifecycleApplication liveEndpointLifecycleApplication, EndpointHealthKey endpointHealthKey, Map<String, Object> lifecycleColumnValues, String recentFailuresStatus, int recentFailureCount) {
        JsonNode jsonNode = readSuccess(liveEndpointLifecycleApplication, liveEndpointLifecycleApplication.inspect(endpointHealthKey));
        assertTransition(jsonNode, lifecycleColumnValues);
        Assertions.assertThat(jsonNode.get("recentFailuresStatus").asString()).isEqualTo(recentFailuresStatus);
        Assertions.assertThat(jsonNode.get("recentFailures").size()).isEqualTo(recentFailureCount);
    }

    private static void assertTransition(JsonNode jsonNode, Map<String, Object> lifecycleColumnValues) {
        Assertions.assertThat(jsonNode.get("state").asString()).isEqualTo(lifecycleColumnValues.get("to_state"));
        Assertions.assertThat(jsonNode.get("revision").asLong()).isEqualTo(lifecycleColumnValues.get("revision"));
        JsonNode transitionJsonNode = jsonNode.get("latestTransition");
        Assertions.assertThat(transitionJsonNode.get("transitionId").asString()).isEqualTo(lifecycleColumnValues.get("transition_id").toString());
        Assertions.assertThat(transitionJsonNode.get("fromState").asString()).isEqualTo(lifecycleColumnValues.get("from_state"));
        Assertions.assertThat(transitionJsonNode.get("actor").asString()).isEqualTo(lifecycleColumnValues.get("actor"));
    }

    private static EndpointHealthKey newKey() {
        return new EndpointHealthKey(UUID.randomUUID(), UUID.randomUUID());
    }
}
