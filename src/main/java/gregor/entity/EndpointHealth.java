package gregor.entity;

import java.time.Instant;
import java.util.List;

public record EndpointHealth(
        EndpointHealthKey endpointHealthKey,
        long revision,
        EndpointHealthState state,
        Instant transitionedAt,
        Instant newestAttemptedAt,
        int consecutiveFailures,
        int consecutiveSuccesses,
        List<EndpointHealthSignal> signals
) {

    private static final int MAXIMUM_RECENT_FAILURES = 10;

    // Signals are ordered oldest to newest.
    public EndpointHealth {
        signals = List.copyOf(signals);
    }

    // Returns the newest failure first.
    public List<EndpointHealthSignal> recentFailures() {
        return this.signals.reversed().stream().filter(EndpointHealthSignal::isFailure).limit(MAXIMUM_RECENT_FAILURES).toList();
    }
}
