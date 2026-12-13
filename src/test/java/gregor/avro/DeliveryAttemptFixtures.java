package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.stream.Stream;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DeliveryAttemptFixtures {

    public static DeliveryAttempt attempt(String attemptId, String eventId, int attemptNumber, DeliveryFailureDetails deliveryFailureDetails) {
        return new DeliveryAttempt(
                attemptId,
                eventId,
                WebhookEnvelopeFixtures.TENANT_ID,
                WebhookEnvelopeFixtures.ENDPOINT_ID,
                "delivery.test",
                attemptNumber,
                DeliveryOutcome.RETRYABLE_FAILURE,
                null,
                25L,
                Instant.parse("2026-01-01T12:00:00.123Z"),
                deliveryFailureDetails,
                2,
                1,
                true,
                2
        );
    }

    public static Stream<DeliveryFailureDetails> invalidDetails() {
        return Stream.of(
                new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, "Foo.Bar"),
                new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, ""),
                new DeliveryFailureDetails(DeliveryFailureType.INVALID_RESPONSE, "1Bad"),
                new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "Café"),
                new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "X".repeat(129)),
                new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, "IOException")
        );
    }
}
