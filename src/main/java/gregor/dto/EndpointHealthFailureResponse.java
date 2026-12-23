package gregor.dto;

import gregor.avro.DeliveryFailureType;
import gregor.entity.EndpointHealthSignal;
import org.apache.commons.lang3.EnumUtils;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.UUID;

public record EndpointHealthFailureResponse(UUID eventId, int replayCount, int attemptNumber, Instant attemptedAt, DeliveryOutcome outcome, @Nullable Integer httpStatus, @Nullable DeliveryFailureType failureType) {

    public static EndpointHealthFailureResponse from(EndpointHealthSignal endpointHealthSignal) {
        return new EndpointHealthFailureResponse(
                endpointHealthSignal.eventId(),
                endpointHealthSignal.replayCount(),
                endpointHealthSignal.attemptNumber(),
                endpointHealthSignal.attemptedAt(),
                endpointHealthSignal.outcome(),
                endpointHealthSignal.httpStatus(),
                // An absent or unknown stored value becomes null.
                EnumUtils.getEnum(DeliveryFailureType.class, endpointHealthSignal.failureType())
        );
    }
}
