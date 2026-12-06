package gregor.entity;

import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;

import java.util.UUID;

public record ReplayCommand(UUID occurrenceId, UUID replayCommandId, DeliveryKey deliveryKey, int sourceReplayCount, int replayCount, int deliveryAttemptCount, StoredWebhookEnvelope storedWebhookEnvelope) {}
