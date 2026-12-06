package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DeliveryAttemptFixtures {

    public static DeliveryAttempt attempt(String attemptId, String eventId, int attemptNumber, String details) {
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
                ByteBuffer.wrap(details.getBytes(StandardCharsets.UTF_8)),
                2,
                1,
                true,
                2
        );
    }
}
