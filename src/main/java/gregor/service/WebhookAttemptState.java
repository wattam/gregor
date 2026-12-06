package gregor.service;

import gregor.avro.WebhookEvent;

public final class WebhookAttemptState {

    private WebhookAttemptState() {
    }

    public static boolean hasValidCounters(WebhookEvent webhookEvent) {
        int generationStartAttemptCount = webhookEvent.getGenerationStartAttemptCount();
        return generationStartAttemptCount >= 0
                && generationStartAttemptCount <= webhookEvent.getDeliveryAttemptCount()
                && webhookEvent.getRetryCount() >= 0
                && webhookEvent.getReplayCount() >= 0
                && (webhookEvent.getReplayCount() != 0 || generationStartAttemptCount == 0);
    }
}
