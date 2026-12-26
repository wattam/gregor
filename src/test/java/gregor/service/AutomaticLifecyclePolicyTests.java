package gregor.service;

import gregor.config.AutomaticDisablementPropertiesFixtures;
import gregor.config.CircuitBreakerPropertiesFixtures;
import gregor.config.properties.AutomaticDisablementProperties;
import gregor.dto.AutomaticLifecycleDecision;
import gregor.dto.DeliveryOutcome;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

class AutomaticLifecyclePolicyTests {

    private static final Instant FIRST_FAILED_AT = Instant.parse("2026-01-01T12:00:00Z");
    private static final Instant LAST_FAILED_AT = Instant.parse("2026-01-02T12:00:00Z");
    private static final Instant RE_ENABLED_AT = Instant.parse("2026-01-03T09:00:00Z");
    private static final AutomaticLifecycleDecision RECOVERY_AUTOMATIC_LIFECYCLE_DECISION = new AutomaticLifecycleDecision(EndpointLifecycleState.ENABLED, "Recovery confirmed: 3 consecutive successes");

    private final AutomaticLifecyclePolicy automaticLifecyclePolicy = new AutomaticLifecyclePolicy(AutomaticDisablementPropertiesFixtures.enabled(), CircuitBreakerPropertiesFixtures.create());

    @ParameterizedTest
    @CsvSource({"20, 2026-01-02T12:00:00Z, true", "19, 2026-01-02T12:00:00Z, false", "20, 2026-01-02T11:59:59.999Z, false"})
    void disablesOnlyWhenTheCountAndThePeriodReachTheirLimits(int failureCount, Instant lastFailedAt, boolean expectedDisablement) {
        EndpointHealth endpointHealth = AutomaticLifecycleFixtures.project(AutomaticLifecycleFixtures.failures(failureCount, FIRST_FAILED_AT, lastFailedAt));

        this.assertDecision(null, endpointHealth, lastFailedAt.plusSeconds(5), expectedDisablement ? disablement("Sustained failure: 20 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z.") : null);
    }

    @ParameterizedTest
    @CsvSource({"2026-01-02T13:00:00Z, true", "2026-01-02T13:00:00.001Z, false", "2026-01-02T11:00:00Z, true"})
    void decidesOnlyWhenTheNewestSignalIsFresh(Instant readAt, boolean expectedDecision) {
        EndpointHealth failingEndpointHealth = AutomaticLifecycleFixtures.project(AutomaticLifecycleFixtures.failures(20, FIRST_FAILED_AT, LAST_FAILED_AT));
        EndpointHealth succeedingEndpointHealth = AutomaticLifecycleFixtures.project(EndpointHealthFixtures.signals("SSS", LAST_FAILED_AT.minus(Duration.ofMinutes(2))));

        Assertions.assertThat(this.automaticLifecyclePolicy.evaluate(null, failingEndpointHealth, readAt).isPresent()).isEqualTo(expectedDecision);
        Assertions.assertThat(this.automaticLifecyclePolicy.evaluate(transitionTo(EndpointLifecycleState.RECOVERING, FIRST_FAILED_AT), succeedingEndpointHealth, readAt).isPresent()).isEqualTo(expectedDecision);
    }

    @Test
    void reportsTheRetainedCountAndTheOriginalStartOfATrimmedRun() {
        EndpointHealth endpointHealth = AutomaticLifecycleFixtures.project(AutomaticLifecycleFixtures.failures(1441, FIRST_FAILED_AT, LAST_FAILED_AT));

        this.assertDecision(null, endpointHealth, LAST_FAILED_AT, disablement("Sustained failure: 100 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z."));
    }

    @Test
    void countsOnlyFailuresAfterTheNewestSuccess() {
        List<EndpointHealthSignal> endpointHealthSignals = Stream.concat(Stream.of(EndpointHealthFixtures.signal(100, FIRST_FAILED_AT.plusSeconds(30), DeliveryOutcome.SUCCEEDED)), AutomaticLifecycleFixtures.failures(20, FIRST_FAILED_AT, LAST_FAILED_AT).stream()).toList();

        this.assertDecision(null, AutomaticLifecycleFixtures.project(endpointHealthSignals), LAST_FAILED_AT, null);
    }

    // The run starts before the cutoff. One failure is exactly at the cutoff, and 30 failures are after it.
    @ParameterizedTest
    @EnumSource(value = EndpointLifecycleState.class, names = {"ENABLED", "RECOVERING"})
    void countsFailuresAndMeasuresThePeriodOnlyAfterTheCutoff(EndpointLifecycleState endpointLifecycleState) {
        Instant lastFailedAt = Instant.parse("2026-01-04T09:00:00Z");
        List<EndpointHealthSignal> earlierEndpointHealthSignals = List.of(EndpointHealthFixtures.signal(100, RE_ENABLED_AT.minus(Duration.ofMinutes(10)), DeliveryOutcome.RETRYABLE_FAILURE), EndpointHealthFixtures.signal(101, RE_ENABLED_AT, DeliveryOutcome.RETRYABLE_FAILURE));
        EndpointHealth endpointHealth = AutomaticLifecycleFixtures.project(Stream.concat(earlierEndpointHealthSignals.stream(), AutomaticLifecycleFixtures.failures(30, RE_ENABLED_AT.plus(Duration.ofMinutes(5)), lastFailedAt).stream()).toList());

        this.assertDecision(transitionTo(endpointLifecycleState, RE_ENABLED_AT), endpointHealth, lastFailedAt, disablement("Sustained failure: 30 consecutive retained failures. Failure period: 2026-01-03T09:00:00Z to 2026-01-04T09:00:00Z."));
        this.assertDecision(transitionTo(endpointLifecycleState, RE_ENABLED_AT.plusMillis(1)), endpointHealth, lastFailedAt, null);
    }

    @Test
    void doesNotDisableARecoveringEndpointForFailuresBeforeTheReEnable() {
        List<EndpointHealthSignal> endpointHealthSignals = Stream.concat(AutomaticLifecycleFixtures.failures(20, FIRST_FAILED_AT, LAST_FAILED_AT).stream(), Stream.of(EndpointHealthFixtures.signal(100, Instant.parse("2026-01-03T09:05:00Z"), DeliveryOutcome.RETRYABLE_FAILURE))).toList();

        this.assertDecision(transitionTo(EndpointLifecycleState.RECOVERING, RE_ENABLED_AT), AutomaticLifecycleFixtures.project(endpointHealthSignals), Instant.parse("2026-01-03T09:05:00Z"), null);
    }

    @Test
    void usesTheStartOfTheRunWhenItIsLaterThanTheCutoff() {
        EndpointHealth endpointHealth = AutomaticLifecycleFixtures.project(AutomaticLifecycleFixtures.failures(20, FIRST_FAILED_AT, LAST_FAILED_AT));

        this.assertDecision(transitionTo(EndpointLifecycleState.ENABLED, FIRST_FAILED_AT.minusSeconds(1)), endpointHealth, LAST_FAILED_AT, disablement("Sustained failure: 20 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z."));
        this.assertDecision(transitionTo(EndpointLifecycleState.ENABLED, FIRST_FAILED_AT), endpointHealth, LAST_FAILED_AT, null);
    }

    @Test
    void keepsTheReasonTextForACountOfOne() {
        AutomaticLifecyclePolicy singleFailureAutomaticLifecyclePolicy = new AutomaticLifecyclePolicy(new AutomaticDisablementProperties(true, 1, Duration.ofMillis(1)), CircuitBreakerPropertiesFixtures.withFailureRule(1, Duration.ofHours(24)));
        EndpointHealth endpointHealth = AutomaticLifecycleFixtures.project(AutomaticLifecycleFixtures.failures(2, FIRST_FAILED_AT, FIRST_FAILED_AT.plusMillis(1)));

        Assertions.assertThat(singleFailureAutomaticLifecyclePolicy.evaluate(transitionTo(EndpointLifecycleState.ENABLED, FIRST_FAILED_AT), endpointHealth, FIRST_FAILED_AT)).contains(disablement("Sustained failure: 1 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-01T12:00:00.001Z."));
    }

    // Signals are one minute apart. The first one is the given number of minutes after the re-enable.
    @ParameterizedTest
    @CsvSource({"SSS, 1, true", "SS, 1, false", "SSS, 0, false", "SSSS, 0, true", "FSSS, 1, true", "SSF, 1, false", "SFSS, 1, false", "SSFS, 1, false"})
    void confirmsRecoveryAfterThreeNewestSuccessesPastTheCutoff(String outcomes, int firstMinute, boolean expectedRecovery) {
        EndpointHealth endpointHealth = AutomaticLifecycleFixtures.project(EndpointHealthFixtures.signals(outcomes, RE_ENABLED_AT.plus(Duration.ofMinutes(firstMinute))));

        this.assertDecision(transitionTo(EndpointLifecycleState.RECOVERING, RE_ENABLED_AT), endpointHealth, endpointHealth.newestAttemptedAt(), expectedRecovery ? RECOVERY_AUTOMATIC_LIFECYCLE_DECISION : null);
    }

    @ParameterizedTest
    @EnumSource(value = EndpointLifecycleState.class, names = {"MANUALLY_DISABLED", "AUTOMATICALLY_DISABLED"})
    void neverChangesADisabledEndpoint(EndpointLifecycleState endpointLifecycleState) {
        EndpointLifecycleTransition endpointLifecycleTransition = transitionTo(endpointLifecycleState, FIRST_FAILED_AT.minusSeconds(1));

        this.assertDecision(endpointLifecycleTransition, AutomaticLifecycleFixtures.project(AutomaticLifecycleFixtures.failures(20, FIRST_FAILED_AT, LAST_FAILED_AT)), LAST_FAILED_AT, null);
        this.assertDecision(endpointLifecycleTransition, AutomaticLifecycleFixtures.project(EndpointHealthFixtures.signals("SSS")), FIRST_FAILED_AT, null);
    }

    @Test
    void leavesAnEnabledEndpointUnchangedAfterSuccesses() {
        EndpointHealth endpointHealth = AutomaticLifecycleFixtures.project(EndpointHealthFixtures.signals("SSS"));

        this.assertDecision(null, endpointHealth, FIRST_FAILED_AT, null);
        this.assertDecision(transitionTo(EndpointLifecycleState.ENABLED, FIRST_FAILED_AT.minusSeconds(1)), endpointHealth, FIRST_FAILED_AT, null);
    }

    private void assertDecision(@Nullable EndpointLifecycleTransition endpointLifecycleTransition, EndpointHealth endpointHealth, Instant readAt, @Nullable AutomaticLifecycleDecision expectedAutomaticLifecycleDecision) {
        Assertions.assertThat(this.automaticLifecyclePolicy.evaluate(endpointLifecycleTransition, endpointHealth, readAt).orElse(null)).isEqualTo(expectedAutomaticLifecycleDecision);
    }

    private static AutomaticLifecycleDecision disablement(String reason) {
        return new AutomaticLifecycleDecision(EndpointLifecycleState.AUTOMATICALLY_DISABLED, reason);
    }

    // The policy reads only the resulting state and the transition time.
    private static EndpointLifecycleTransition transitionTo(EndpointLifecycleState endpointLifecycleState, Instant transitionedAt) {
        return new EndpointLifecycleTransition(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, 1L, EndpointLifecycleTransitionFixtures.TRANSITION_ID, EndpointLifecycleState.ENABLED, endpointLifecycleState, "alice", EndpointLifecycleActorType.OPERATOR, "Receiver maintenance", transitionedAt);
    }
}
