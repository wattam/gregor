package gregor.entity;

import gregor.dto.StoredWebhookEnvelope;

import java.time.Instant;
import java.util.UUID;

public record DeadLetterOccurrence(UUID occurrenceId, UUID eventId, int replayCount, StoredWebhookEnvelope storedWebhookEnvelope, Instant deadLetteredAt, Instant expiresAt, boolean replayAccepted) {
}
