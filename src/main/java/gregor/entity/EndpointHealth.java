package gregor.entity;

import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.List;

// Failing since is the start of the current failure run, and is null when the newest signal is a success.
public record EndpointHealth(EndpointHealthKey endpointHealthKey, long revision, EndpointHealthState state, Instant transitionedAt, Instant newestAttemptedAt, @Nullable Instant failingSince, int consecutiveFailures, int consecutiveSuccesses, List<EndpointHealthSignal> signals) {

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
