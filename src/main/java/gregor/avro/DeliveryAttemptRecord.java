package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DeliveryAttemptRecord {

    static final int MAXIMUM_DETAILS_BYTES = 256;

    public static DeliveryAttempt.Builder builder(WebhookEvent webhookEvent, UUID attemptId) {
        return DeliveryAttempt
                .newBuilder()
                .setAttemptId(attemptId.toString())
                .setEventId(webhookEvent.getEventId())
                .setTenantId(webhookEvent.getTenantId())
                .setEndpointId(webhookEvent.getEndpointId())
                .setEventType(webhookEvent.getEventType())
                .setAttemptNumber(webhookEvent.getDeliveryAttemptCount())
                .setRetryCount(webhookEvent.getRetryCount())
                .setReplayCount(webhookEvent.getReplayCount())
                .setGenerationStartAttemptCount(webhookEvent.getGenerationStartAttemptCount());
    }

    public static ByteBuffer encodeDetails(ObjectMapper objectMapper, Map<String, String> details) {
        byte[] detailsBytes = objectMapper.writeValueAsBytes(details);
        // Keep the attempt publishable even if the transport exception has an unusually long class name.
        return ByteBuffer.wrap(detailsBytes.length <= MAXIMUM_DETAILS_BYTES ? detailsBytes : "{}".getBytes(StandardCharsets.UTF_8));
    }
}
