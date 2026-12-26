package gregor.entity;

import gregor.dto.DeliveryOutcome;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointHealthFixtures {

    public static final Instant FIRST_ATTEMPTED_AT = Instant.parse("2026-01-01T12:00:00Z");
    public static final EndpointHealthKey ENDPOINT_HEALTH_KEY = new EndpointHealthKey(UUID.fromString("00000000-0000-0000-0000-000000000001"), UUID.fromString("00000000-0000-0000-0000-000000000002"));

    public static List<EndpointHealthSignal> signals(String outcomes) {
        return signals(outcomes, FIRST_ATTEMPTED_AT);
    }

    // Maps F to a retryable failure and S to a success. Signals are one minute apart, oldest first.
    public static List<EndpointHealthSignal> signals(String outcomes, Instant firstAttemptedAt) {
        return IntStream.range(0, outcomes.length()).mapToObj(index -> signal(index + 1, firstAttemptedAt.plus(Duration.ofMinutes(index)), outcomes.charAt(index) == 'S' ? DeliveryOutcome.SUCCEEDED : DeliveryOutcome.RETRYABLE_FAILURE)).toList();
    }

    public static EndpointHealthSignal signal(int eventNumber, Instant attemptedAt, DeliveryOutcome deliveryOutcome) {
        UUID eventId = new UUID(0L, eventNumber);
        return switch (deliveryOutcome) {
            case SUCCEEDED -> new EndpointHealthSignal(eventId, 0, 1, attemptedAt, deliveryOutcome, 204, null);
            case RETRYABLE_FAILURE -> new EndpointHealthSignal(eventId, 0, 1, attemptedAt, deliveryOutcome, 503, "HTTP_FAILURE");
            case PERMANENT_FAILURE -> new EndpointHealthSignal(eventId, 0, 1, attemptedAt, deliveryOutcome, 400, "HTTP_FAILURE");
        };
    }

    // Failing since is the first failure after the newest success. Use the EndpointHealth constructor for a run that started before its oldest retained signal.
    public static EndpointHealth health(EndpointHealthKey endpointHealthKey, long revision, EndpointHealthState endpointHealthState, Instant transitionedAt, int consecutiveFailures, int consecutiveSuccesses, List<EndpointHealthSignal> endpointHealthSignals) {
        return new EndpointHealth(endpointHealthKey, revision, endpointHealthState, transitionedAt, endpointHealthSignals.getLast().attemptedAt(), failingSince(endpointHealthSignals), consecutiveFailures, consecutiveSuccesses, endpointHealthSignals);
    }

    public static @Nullable Instant failingSince(List<EndpointHealthSignal> endpointHealthSignals) {
        return endpointHealthSignals.reversed().stream().takeWhile(EndpointHealthSignal::isFailure).reduce((_, olderEndpointHealthSignal) -> olderEndpointHealthSignal).map(EndpointHealthSignal::attemptedAt).orElse(null);
    }

    public static DeliveryAttempt storedAttempt(EndpointHealthKey endpointHealthKey, EndpointHealthSignal endpointHealthSignal, Map<String, String> details) {
        return new DeliveryAttempt(new DeliveryAttemptKey(endpointHealthKey.tenantId(), endpointHealthSignal.eventId(), endpointHealthKey.endpointId(), endpointHealthSignal.replayCount(), endpointHealthSignal.attemptNumber()), UUID.fromString("00000000-0000-0000-0000-000000000099"), "health.test", endpointHealthSignal.outcome(), endpointHealthSignal.httpStatus(), 12L, endpointHealthSignal.attemptedAt(), details, 0, 0, false);
    }
}
