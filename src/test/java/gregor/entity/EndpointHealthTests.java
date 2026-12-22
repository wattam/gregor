package gregor.entity;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.LongStream;

class EndpointHealthTests {

    @ParameterizedTest
    @CsvSource({"10, 1", "11, 2"})
    void returnsTheNewestTenRetainedFailuresNewestFirst(int failureCount, long oldestExpectedEventNumber) {
        List<EndpointHealthSignal> endpointHealthSignals = EndpointHealthFixtures.signals("F".repeat(failureCount) + "S");
        EndpointHealth endpointHealth = health(endpointHealthSignals);

        List<UUID> expectedEventIds = LongStream.rangeClosed(oldestExpectedEventNumber, failureCount).mapToObj(eventNumber -> new UUID(0L, eventNumber)).toList().reversed();
        Assertions.assertThat(endpointHealth.recentFailures()).hasSize(10).extracting(EndpointHealthSignal::eventId).containsExactlyElementsOf(expectedEventIds);
        Assertions.assertThat(endpointHealth.signals()).containsAll(endpointHealth.recentFailures());
    }

    @Test
    void keepsFailuresVisibleAfterRecovery() {
        List<EndpointHealthSignal> endpointHealthSignals = EndpointHealthFixtures.signals("FSFSSS");

        Assertions.assertThat(health(endpointHealthSignals).recentFailures()).containsExactly(endpointHealthSignals.get(2), endpointHealthSignals.get(0));
    }

    @Test
    void snapshotsTheSignals() {
        List<EndpointHealthSignal> mutableEndpointHealthSignals = new ArrayList<>(EndpointHealthFixtures.signals("SF"));
        EndpointHealth endpointHealth = health(mutableEndpointHealthSignals);

        mutableEndpointHealthSignals.clear();

        Assertions.assertThat(endpointHealth.signals()).containsExactlyElementsOf(EndpointHealthFixtures.signals("SF"));
    }

    private static EndpointHealth health(List<EndpointHealthSignal> endpointHealthSignals) {
        return EndpointHealthFixtures.health(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, 1L, EndpointHealthState.DEGRADED, EndpointHealthFixtures.FIRST_ATTEMPTED_AT, 0, 1, endpointHealthSignals);
    }
}
