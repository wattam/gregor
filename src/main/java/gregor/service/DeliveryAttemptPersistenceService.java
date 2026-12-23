package gregor.service;

import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptRecord;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.component.UuidParser;
import gregor.dto.DeliveryOutcome;
import gregor.entity.DeliveryAttemptKey;
import gregor.entity.EndpointHealthKey;
import gregor.repository.DeliveryAttemptRepository;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
@RequiredArgsConstructor
public class DeliveryAttemptPersistenceService {

    private static final Pattern SIMPLE_CLASS_NAME = Pattern.compile("[A-Za-z_$][A-Za-z0-9_$]*");

    private final DeliveryAttemptRepository deliveryAttemptRepository;
    private final EndpointHealthService endpointHealthService;
    private final EndpointCircuitBreakerService endpointCircuitBreakerService;

    public void persist(DeliveryAttempt deliveryAttempt) {
        DeliveryAttemptKey deliveryAttemptKey = new DeliveryAttemptKey(
                parseId(deliveryAttempt.getTenantId()),
                parseId(deliveryAttempt.getEventId()),
                parseId(deliveryAttempt.getEndpointId()),
                deliveryAttempt.getReplayCount(),
                deliveryAttempt.getAttemptNumber()
        );
        gregor.entity.DeliveryAttempt storedDeliveryAttempt = this.deliveryAttemptRepository.insertIfAbsent(new gregor.entity.DeliveryAttempt(
                deliveryAttemptKey,
                parseId(deliveryAttempt.getAttemptId()),
                deliveryAttempt.getEventType(),
                DeliveryOutcome.valueOf(deliveryAttempt.getOutcome().name()),
                deliveryAttempt.getHttpStatus(),
                deliveryAttempt.getLatencyMs(),
                deliveryAttempt.getAttemptedAt(),
                mapDetails(deliveryAttempt.getDetails()),
                deliveryAttempt.getRetryCount(),
                deliveryAttempt.getGenerationStartAttemptCount(),
                deliveryAttempt.getDeadLettered()
        ));
        this.endpointHealthService.project(storedDeliveryAttempt);
        this.endpointCircuitBreakerService.evaluate(new EndpointHealthKey(storedDeliveryAttempt.tenantId(), storedDeliveryAttempt.endpointId()));
    }

    private static UUID parseId(String id) {
        return UuidParser.parse(id, "Delivery attempt IDs must be UUIDs");
    }

    private static Map<String, String> mapDetails(@Nullable DeliveryFailureDetails deliveryFailureDetails) {
        if (Objects.isNull(deliveryFailureDetails)) {
            return Map.of();
        }
        DeliveryFailureType deliveryFailureType = deliveryFailureDetails.getType();
        String exceptionClass = deliveryFailureDetails.getExceptionClass();
        if (Objects.isNull(deliveryFailureType)
                || Objects.nonNull(exceptionClass)
                && (Objects.equals(deliveryFailureType, DeliveryFailureType.HTTP_FAILURE) || exceptionClass.length() > DeliveryAttemptRecord.MAXIMUM_EXCEPTION_CLASS_LENGTH || !SIMPLE_CLASS_NAME.matcher(exceptionClass).matches())) {
            throw new IllegalArgumentException("Delivery attempt details are invalid");
        }

        String message = switch (deliveryFailureType) {
            case HTTP_FAILURE -> null;
            case TIMEOUT -> "Webhook request timed out.";
            case INVALID_RESPONSE -> "Webhook response was invalid.";
            case CONNECTION_FAILURE -> "Webhook connection failed.";
        };
        if (Objects.isNull(message)) {
            return Map.of("type", deliveryFailureType.name());
        }
        return Objects.isNull(exceptionClass) ? Map.of("type", deliveryFailureType.name(), "message", message) : Map.of("type", deliveryFailureType.name(), "message", message, "exceptionClass", exceptionClass);
    }
}
