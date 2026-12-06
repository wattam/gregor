package gregor.service;

import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.ReplayEventRecord;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEvent;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.component.UuidParser;
import gregor.config.properties.WebhookProperties;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class DeadLetterOccurrenceService {

    private final ConfluentAvroValueReader confluentAvroValueReader;
    private final WebhookEnvelopeCodec webhookEnvelopeCodec;
    private final DeadLetterOccurrenceIds deadLetterOccurrenceIds;
    private final DeadLetterRetention deadLetterRetention;
    private final DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;

    public void persistKafkaRecord(byte[] valueBytes, @Nullable Object timestamp) {
        StoredWebhookEnvelope storedWebhookEnvelope = this.confluentAvroValueReader.unframeWebhookEvent(valueBytes);
        WebhookEvent webhookEvent = this.webhookEnvelopeCodec.decode(storedWebhookEnvelope);
        UUID eventId = UuidParser.parse(webhookEvent.getEventId(), "Webhook envelope event ID must be a UUID");
        UUID tenantId = UuidParser.parse(webhookEvent.getTenantId(), "Webhook envelope tenant ID must be a UUID");
        UUID endpointId = UuidParser.parse(webhookEvent.getEndpointId(), "Webhook envelope endpoint ID must be a UUID");
        DeliveryKey deliveryKey = new DeliveryKey(tenantId, eventId, endpointId);
        int replayCount = requireReplayCount(webhookEvent);
        Instant deadLetteredAt = requireKafkaTimestamp(timestamp);
        UUID occurrenceId = this.deadLetterOccurrenceIds.create(eventId);
        requireOccurrenceId(occurrenceId, eventId);

        Instant expiresAt = this.deadLetterRetention.deadline(deadLetteredAt);
        this.deadLetterOccurrenceRepository.insertIfAbsent(new DeadLetterOccurrence(
                occurrenceId,
                deliveryKey,
                replayCount,
                storedWebhookEnvelope,
                webhookEvent.getDeliveryAttemptCount(),
                ReplayEventRecord.maximumDatumSize(webhookEvent, WebhookProperties.MAXIMUM_ATTEMPTS),
                WebhookAttemptState.hasValidCounters(webhookEvent),
                deadLetteredAt,
                expiresAt
        ));
    }

    private static Instant requireKafkaTimestamp(@Nullable Object timestamp) {
        if (!(timestamp instanceof Long timestampMillis) || timestampMillis < 0L) {
            throw new IllegalArgumentException("Dead-letter Kafka record timestamp must be nonnegative epoch milliseconds");
        }
        return Instant.ofEpochMilli(timestampMillis);
    }

    private static int requireReplayCount(WebhookEvent webhookEvent) {
        int replayCount = webhookEvent.getReplayCount();
        if (replayCount < 0) {
            throw new IllegalArgumentException("Dead-letter replay count must be nonnegative");
        }
        return replayCount;
    }

    private static void requireOccurrenceId(UUID occurrenceId, UUID eventId) {
        if (Objects.isNull(occurrenceId)) {
            throw new IllegalArgumentException("Dead-letter occurrence ID is required");
        }
        if (Objects.equals(occurrenceId, eventId)) {
            throw new IllegalArgumentException("Dead-letter occurrence ID must differ from the event ID");
        }
        if (DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId) != DeadLetterOccurrenceIds.bucketForEvent(eventId)) {
            throw new IllegalArgumentException("Dead-letter occurrence ID has the wrong bucket");
        }
    }
}
