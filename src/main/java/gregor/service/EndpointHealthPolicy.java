package gregor.service;

import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.IntStream;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointHealthPolicy {

    private static final Duration WINDOW = Duration.ofHours(24);
    private static final int MAXIMUM_SIGNALS = 100;
    private static final int UNHEALTHY_FAILURES = 5;
    private static final int RECOVERY_SUCCESSES = 3;
    // Event IDs are compared as text because UUID.compareTo is signed.
    private static final Comparator<EndpointHealthSignal> OLDEST_TO_NEWEST = Comparator.comparing(EndpointHealthSignal::attemptedAt).thenComparing(endpointHealthSignal -> endpointHealthSignal.eventId().toString()).thenComparingInt(EndpointHealthSignal::replayCount).thenComparingInt(EndpointHealthSignal::attemptNumber);

    public static Optional<EndpointHealth> apply(@Nullable EndpointHealth storedEndpointHealth, EndpointHealthKey endpointHealthKey, EndpointHealthSignal endpointHealthSignal) {
        List<EndpointHealthSignal> storedSignals = Objects.isNull(storedEndpointHealth) ? List.of() : storedEndpointHealth.signals();
        if (storedSignals.stream().anyMatch(endpointHealthSignal::hasSameIdentity)) {
            return Optional.empty();
        }
        List<EndpointHealthSignal> candidateSignals = new ArrayList<>(storedSignals);
        candidateSignals.add(endpointHealthSignal);
        long revision = Objects.isNull(storedEndpointHealth) ? 1L : storedEndpointHealth.revision() + 1L;
        EndpointHealth updatedEndpointHealth = derive(storedEndpointHealth, endpointHealthKey, revision, candidateSignals);
        return updatedEndpointHealth.signals().contains(endpointHealthSignal) ? Optional.of(updatedEndpointHealth) : Optional.empty();
    }

    // A consistent record equals the record derived from its own signals. The newest signal time never decreases, so no transition can be later than it.
    static boolean isConsistent(EndpointHealth storedEndpointHealth) {
        EndpointHealth derivedEndpointHealth = derive(storedEndpointHealth, storedEndpointHealth.endpointHealthKey(), storedEndpointHealth.revision(), storedEndpointHealth.signals());
        return Objects.equals(storedEndpointHealth, derivedEndpointHealth) && !storedEndpointHealth.transitionedAt().isAfter(storedEndpointHealth.newestAttemptedAt()) && hasDistinctIdentities(storedEndpointHealth.signals());
    }

    private static boolean hasDistinctIdentities(List<EndpointHealthSignal> endpointHealthSignals) {
        return IntStream.range(1, endpointHealthSignals.size()).noneMatch(index -> endpointHealthSignals.subList(0, index).stream().anyMatch(endpointHealthSignals.get(index)::hasSameIdentity));
    }

    private static EndpointHealth derive(@Nullable EndpointHealth storedEndpointHealth, EndpointHealthKey endpointHealthKey, long revision, List<EndpointHealthSignal> candidateSignals) {
        List<EndpointHealthSignal> retainedSignals = retain(candidateSignals);
        Instant newestAttemptedAt = retainedSignals.getLast().attemptedAt();
        int consecutiveFailures = countConsecutive(retainedSignals, true);
        int consecutiveSuccesses = countConsecutive(retainedSignals, false);
        EndpointHealthState endpointHealthState = selectState(retainedSignals, consecutiveFailures, consecutiveSuccesses);
        boolean sameState = Objects.nonNull(storedEndpointHealth) && Objects.equals(storedEndpointHealth.state(), endpointHealthState);
        return new EndpointHealth(endpointHealthKey, revision, endpointHealthState, sameState ? storedEndpointHealth.transitionedAt() : newestAttemptedAt, newestAttemptedAt, deriveFailingSince(storedEndpointHealth, retainedSignals, consecutiveFailures), consecutiveFailures, consecutiveSuccesses, retainedSignals);
    }

    // Trimming keeps a continuous run, so the stored start can be earlier than every retained signal.
    private static @Nullable Instant deriveFailingSince(@Nullable EndpointHealth storedEndpointHealth, List<EndpointHealthSignal> retainedSignals, int consecutiveFailures) {
        if (consecutiveFailures == 0) {
            return null;
        }
        Instant firstFailedAt = retainedSignals.get(retainedSignals.size() - consecutiveFailures).attemptedAt();
        boolean successRetained = consecutiveFailures < retainedSignals.size();
        if (successRetained || Objects.isNull(storedEndpointHealth) || retainedSignals.stream().noneMatch(storedEndpointHealth.signals()::contains)) {
            return firstFailedAt;
        }
        Instant storedFailingSince = storedEndpointHealth.failingSince();
        return Objects.isNull(storedFailingSince) || firstFailedAt.isBefore(storedFailingSince) ? firstFailedAt : storedFailingSince;
    }

    private static List<EndpointHealthSignal> retain(List<EndpointHealthSignal> candidateSignals) {
        List<EndpointHealthSignal> orderedSignals = candidateSignals.stream().sorted(OLDEST_TO_NEWEST).toList();
        Instant windowStart = orderedSignals.getLast().attemptedAt().minus(WINDOW);
        List<EndpointHealthSignal> windowSignals = orderedSignals.stream().filter(orderedSignal -> !orderedSignal.attemptedAt().isBefore(windowStart)).toList();
        return windowSignals.subList(Math.max(0, windowSignals.size() - MAXIMUM_SIGNALS), windowSignals.size());
    }

    private static int countConsecutive(List<EndpointHealthSignal> retainedSignals, boolean failure) {
        return (int) retainedSignals.reversed().stream().takeWhile(retainedSignal -> retainedSignal.isFailure() == failure).count();
    }

    private static EndpointHealthState selectState(List<EndpointHealthSignal> retainedSignals, int consecutiveFailures, int consecutiveSuccesses) {
        if (consecutiveFailures >= UNHEALTHY_FAILURES) {
            return EndpointHealthState.UNHEALTHY;
        }
        if (consecutiveSuccesses >= RECOVERY_SUCCESSES || retainedSignals.stream().noneMatch(EndpointHealthSignal::isFailure)) {
            return EndpointHealthState.HEALTHY;
        }
        return EndpointHealthState.DEGRADED;
    }
}
