package gregor.entity;

import gregor.dto.DeliveryOutcome;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record DeliveryAttempt(
        UUID attemptId,
        UUID eventId,
        UUID tenantId,
        UUID endpointId,
        String eventType,
        int attemptNumber,
        DeliveryOutcome outcome,
        Integer httpStatus,
        long latencyMs,
        Instant attemptedAt,
        Map<String, String> details,
        int retryCount,
        int replayCount,
        boolean deadLettered
) {

    public DeliveryAttempt {
        details = Map.copyOf(details);
    }
}
