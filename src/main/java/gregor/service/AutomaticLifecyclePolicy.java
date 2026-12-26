package gregor.service;

import gregor.config.properties.AutomaticDisablementProperties;
import gregor.config.properties.CircuitBreakerProperties;
import gregor.dto.AutomaticLifecycleDecision;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

@Component
public class AutomaticLifecyclePolicy {

    private static final Duration MAXIMUM_SIGNAL_AGE = Duration.ofHours(1);
    private static final int RECOVERY_SUCCESSES = 3;
    private static final String RECOVERY_REASON = "Recovery confirmed: 3 consecutive successes";

    private final AutomaticDisablementProperties automaticDisablementProperties;

    public AutomaticLifecyclePolicy(AutomaticDisablementProperties automaticDisablementProperties, CircuitBreakerProperties circuitBreakerProperties) {
        if (automaticDisablementProperties.enabled() && automaticDisablementProperties.failureThreshold() < circuitBreakerProperties.failureThreshold()) {
            throw new IllegalArgumentException("Automatic disablement failure-threshold must be at least the circuit breaker failure-threshold");
        }
        this.automaticDisablementProperties = automaticDisablementProperties;
    }

    public boolean isEnabled() {
        return this.automaticDisablementProperties.enabled();
    }

    // Only the freshness check uses the wall clock. Counts and periods use signal times and stored times.
    public Optional<AutomaticLifecycleDecision> evaluate(@Nullable EndpointLifecycleTransition latestEndpointLifecycleTransition, EndpointHealth endpointHealth, Instant readAt) {
        EndpointLifecycleState endpointLifecycleState = Objects.isNull(latestEndpointLifecycleTransition) ? EndpointLifecycleState.ENABLED : latestEndpointLifecycleTransition.toState();
        if (!EndpointLifecyclePolicy.permitsDelivery(endpointLifecycleState) || endpointHealth.newestAttemptedAt().isBefore(readAt.minus(MAXIMUM_SIGNAL_AGE))) {
            return Optional.empty();
        }
        Instant cutoff = Objects.isNull(latestEndpointLifecycleTransition) ? null : latestEndpointLifecycleTransition.transitionedAt();
        if (Objects.equals(endpointLifecycleState, EndpointLifecycleState.RECOVERING) && isRecoveryConfirmed(endpointHealth, cutoff)) {
            return Optional.of(new AutomaticLifecycleDecision(EndpointLifecycleState.ENABLED, RECOVERY_REASON));
        }
        return this.disableIfFailing(endpointHealth, cutoff);
    }

    private Optional<AutomaticLifecycleDecision> disableIfFailing(EndpointHealth endpointHealth, @Nullable Instant cutoff) {
        long countedFailures = endpointHealth.signals().reversed().stream().takeWhile(EndpointHealthSignal::isFailure).filter(endpointHealthSignal -> isAfterCutoff(endpointHealthSignal, cutoff)).count();
        if (countedFailures < this.automaticDisablementProperties.failureThreshold()) {
            return Optional.empty();
        }
        Instant failingSince = Objects.requireNonNull(endpointHealth.failingSince());
        Instant periodStart = Objects.nonNull(cutoff) && cutoff.isAfter(failingSince) ? cutoff : failingSince;
        Instant periodEnd = endpointHealth.newestAttemptedAt();
        if (Duration.between(periodStart, periodEnd).compareTo(this.automaticDisablementProperties.failurePeriod()) < 0) {
            return Optional.empty();
        }
        String reason = "Sustained failure: %s consecutive retained failures. Failure period: %s to %s.".formatted(countedFailures, periodStart, periodEnd);
        return Optional.of(new AutomaticLifecycleDecision(EndpointLifecycleState.AUTOMATICALLY_DISABLED, reason));
    }

    private static boolean isRecoveryConfirmed(EndpointHealth endpointHealth, @Nullable Instant cutoff) {
        List<EndpointHealthSignal> newestSignals = endpointHealth.signals().reversed().stream().limit(RECOVERY_SUCCESSES).toList();
        return newestSignals.size() == RECOVERY_SUCCESSES && newestSignals.stream().allMatch(endpointHealthSignal -> !endpointHealthSignal.isFailure() && isAfterCutoff(endpointHealthSignal, cutoff));
    }

    private static boolean isAfterCutoff(EndpointHealthSignal endpointHealthSignal, @Nullable Instant cutoff) {
        return Objects.isNull(cutoff) || endpointHealthSignal.attemptedAt().isAfter(cutoff);
    }
}
