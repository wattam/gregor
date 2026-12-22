package gregor.entity;

import gregor.dto.DeliveryOutcome;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

class EndpointHealthSignalTests {

    private static final UUID TENANT_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID ENDPOINT_ID = UUID.fromString("00000000-0000-0000-0000-000000000002");
    private static final UUID EVENT_ID = UUID.fromString("00000000-0000-0000-0000-000000000010");
    private static final Instant ATTEMPTED_AT = Instant.parse("2026-01-01T12:00:00.123Z");

    @Test
    void mapsAStoredFailureWithItsStatusAndType() {
        DeliveryAttempt deliveryAttempt = storedAttempt(DeliveryOutcome.RETRYABLE_FAILURE, 503, Map.of("type", "TIMEOUT", "message", "Webhook request timed out.", "exceptionClass", "HttpTimeoutException"));

        Assertions.assertThat(EndpointHealthSignal.from(deliveryAttempt)).isEqualTo(new EndpointHealthSignal(EVENT_ID, 2, 7, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE, 503, "TIMEOUT"));
    }

    @Test
    void acceptsAStoredFailureWithoutStatusOrType() {
        DeliveryAttempt deliveryAttempt = storedAttempt(DeliveryOutcome.PERMANENT_FAILURE, null, Map.of());

        Assertions.assertThat(EndpointHealthSignal.from(deliveryAttempt)).isEqualTo(new EndpointHealthSignal(EVENT_ID, 2, 7, ATTEMPTED_AT, DeliveryOutcome.PERMANENT_FAILURE, null, null));
    }

    @ParameterizedTest
    @CsvSource({"SUCCEEDED, false", "RETRYABLE_FAILURE, true", "PERMANENT_FAILURE, true"})
    void classifiesOnlyFailureOutcomesAsFailures(DeliveryOutcome deliveryOutcome, boolean expectedFailure) {
        Assertions.assertThat(new EndpointHealthSignal(EVENT_ID, 0, 1, ATTEMPTED_AT, deliveryOutcome, null, null).isFailure()).isEqualTo(expectedFailure);
    }

    @ParameterizedTest
    @CsvSource({"00000000-0000-0000-0000-000000000010, 2, 7, true", "00000000-0000-0000-0000-000000000011, 2, 7, false", "00000000-0000-0000-0000-000000000010, 3, 7, false", "00000000-0000-0000-0000-000000000010, 2, 8, false"})
    void identifiesASignalByEventReplayAndAttemptOnly(UUID eventId, int replayCount, int attemptNumber, boolean expectedSameIdentity) {
        EndpointHealthSignal storedEndpointHealthSignal = new EndpointHealthSignal(EVENT_ID, 2, 7, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE, 503, "HTTP_FAILURE");
        EndpointHealthSignal receivedEndpointHealthSignal = new EndpointHealthSignal(eventId, replayCount, attemptNumber, ATTEMPTED_AT.plusSeconds(1), DeliveryOutcome.SUCCEEDED, 204, null);

        Assertions.assertThat(storedEndpointHealthSignal.hasSameIdentity(receivedEndpointHealthSignal)).isEqualTo(expectedSameIdentity);
    }

    private static DeliveryAttempt storedAttempt(DeliveryOutcome deliveryOutcome, Integer httpStatus, Map<String, String> details) {
        return new DeliveryAttempt(new DeliveryAttemptKey(TENANT_ID, EVENT_ID, ENDPOINT_ID, 2, 7), UUID.randomUUID(), "health.test", deliveryOutcome, httpStatus, 25L, ATTEMPTED_AT, details, 1, 5, false);
    }
}
