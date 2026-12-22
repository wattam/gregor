package gregor.entity;

import gregor.dto.DeliveryOutcome;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record EndpointHealthSignal(UUID eventId, int replayCount, int attemptNumber, Instant attemptedAt, DeliveryOutcome outcome, @Nullable Integer httpStatus, @Nullable String failureType) {

    public static EndpointHealthSignal from(DeliveryAttempt deliveryAttempt) {
        return new EndpointHealthSignal(
                deliveryAttempt.eventId(),
                deliveryAttempt.replayCount(),
                deliveryAttempt.attemptNumber(),
                deliveryAttempt.attemptedAt(),
                deliveryAttempt.outcome(),
                deliveryAttempt.httpStatus(),
                Objects.requireNonNull(deliveryAttempt.details()).get("type")
        );
    }

    public boolean isFailure() {
        return !Objects.equals(this.outcome, DeliveryOutcome.SUCCEEDED);
    }

    public boolean hasSameIdentity(EndpointHealthSignal endpointHealthSignal) {
        return Objects.equals(this.eventId, endpointHealthSignal.eventId()) && this.replayCount == endpointHealthSignal.replayCount() && this.attemptNumber == endpointHealthSignal.attemptNumber();
    }
}
