package gregor.service;

import gregor.avro.DeliveryAttempt;
import gregor.component.RestComponent;
import gregor.dto.DeliveryOutcome;
import gregor.repository.DeliveryAttemptRepository;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Service;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

@Service
@RequiredArgsConstructor
public class DeliveryAttemptPersistenceService {

    private static final Set<String> AUDIT_FIELDS = Set.of("type", "exceptionClass", "message");
    private static final Pattern SIMPLE_CLASS_NAME = Pattern.compile("[A-Za-z_$][A-Za-z0-9_$]*");

    private final DeliveryAttemptRepository deliveryAttemptRepository;
    private final ObjectMapper objectMapper;

    public void persist(DeliveryAttempt deliveryAttempt) {
        this.deliveryAttemptRepository.insertIfAbsent(new gregor.entity.DeliveryAttempt(
                parseId(deliveryAttempt.getAttemptId()),
                parseId(deliveryAttempt.getEventId()),
                parseId(deliveryAttempt.getTenantId()),
                parseId(deliveryAttempt.getEndpointId()),
                deliveryAttempt.getEventType(),
                deliveryAttempt.getAttemptNumber(),
                DeliveryOutcome.valueOf(deliveryAttempt.getOutcome().name()),
                deliveryAttempt.getHttpStatus(),
                deliveryAttempt.getLatencyMs(),
                deliveryAttempt.getAttemptedAt(),
                this.parseDetails(deliveryAttempt.getDetails()),
                deliveryAttempt.getRetryCount(),
                deliveryAttempt.getReplayCount(),
                deliveryAttempt.getDeadLettered()
        ));
    }

    private static UUID parseId(String id) {
        try {
            UUID uuid = UUID.fromString(id);
            if (Objects.equals(uuid.toString(), StringUtils.toRootLowerCase(id))) {
                return uuid;
            }
        } catch (IllegalArgumentException | NullPointerException exception) {
            throw new IllegalArgumentException("Delivery attempt IDs must be UUIDs");
        }
        throw new IllegalArgumentException("Delivery attempt IDs must be UUIDs");
    }

    private Map<String, String> parseDetails(ByteBuffer detailsByteBuffer) {
        try {
            ByteBuffer byteBuffer = detailsByteBuffer.duplicate();
            byte[] detailBytes = new byte[byteBuffer.remaining()];
            byteBuffer.get(detailBytes);
            JsonNode jsonNode = this.objectMapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(detailBytes);
            if (!jsonNode.isObject()) {
                throw new IllegalArgumentException();
            }
            Map<String, String> details = new HashMap<>();
            jsonNode.properties().forEach(entry -> {
                if (!AUDIT_FIELDS.contains(entry.getKey()) || !entry.getValue().isString()) {
                    throw new IllegalArgumentException();
                }
                details.put(entry.getKey(), entry.getValue().stringValue());
            });
            String failureType = details.get("type");
            String expectedMessage = switch (failureType) {
                case null -> null;
                case "HTTP_FAILURE" -> null;
                case "TIMEOUT" -> RestComponent.TIMEOUT_MESSAGE;
                case "INVALID_RESPONSE" -> RestComponent.INVALID_RESPONSE_MESSAGE;
                case "CONNECTION_FAILURE" -> RestComponent.CONNECTION_FAILURE_MESSAGE;
                default -> throw new IllegalArgumentException();
            };
            String exceptionClass = details.get("exceptionClass");
            String message = details.get("message");
            if ((Objects.nonNull(exceptionClass) && !SIMPLE_CLASS_NAME.matcher(exceptionClass).matches()) || (Objects.nonNull(message) && !Objects.equals(message, expectedMessage))) {
                throw new IllegalArgumentException();
            }
            return details;
        } catch (RuntimeException exception) {
            throw new IllegalArgumentException("Delivery attempt details must contain valid audit JSON");
        }
    }
}
