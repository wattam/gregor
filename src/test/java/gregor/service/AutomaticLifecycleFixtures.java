package gregor.service;

import gregor.dto.DeliveryOutcome;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthSignal;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class AutomaticLifecycleFixtures {

    static EndpointHealth project(List<EndpointHealthSignal> endpointHealthSignals) {
        EndpointHealth endpointHealth = null;
        for (EndpointHealthSignal endpointHealthSignal : endpointHealthSignals) {
            endpointHealth = EndpointHealthPolicy.apply(endpointHealth, EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, endpointHealthSignal).orElseThrow();
        }
        return endpointHealth;
    }

    // Failures are one minute apart from the first time, except the last one. Both failure outcomes alternate.
    static List<EndpointHealthSignal> failures(int failureCount, Instant firstAttemptedAt, Instant lastAttemptedAt) {
        Stream<EndpointHealthSignal> earlierEndpointHealthSignals = IntStream.range(0, failureCount - 1).mapToObj(index -> EndpointHealthFixtures.signal(index + 1, firstAttemptedAt.plus(Duration.ofMinutes(index)), index % 2 == 0 ? DeliveryOutcome.RETRYABLE_FAILURE : DeliveryOutcome.PERMANENT_FAILURE));
        return Stream.concat(earlierEndpointHealthSignals, Stream.of(EndpointHealthFixtures.signal(failureCount, lastAttemptedAt, DeliveryOutcome.RETRYABLE_FAILURE))).toList();
    }
}
