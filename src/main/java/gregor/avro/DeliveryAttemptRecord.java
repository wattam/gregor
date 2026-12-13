package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.util.UUID;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DeliveryAttemptRecord {

    public static final int MAXIMUM_EXCEPTION_CLASS_LENGTH = 128;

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
}
