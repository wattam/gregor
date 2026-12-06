package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.UUID;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class ReplayEventRecord {

    public static final int KAFKA_REQUEST_BYTES = 1_049_600;

    // Kafka v2 batch (61), producer record bound (21), key (36), key/value lengths (1/4),
    // empty headers count (1), and Confluent schema ID prefix (5). The value length uses four bytes at the cutoff.
    private static final int KAFKA_OVERHEAD_BYTES = 61 + 21 + 36 + 1 + 4 + 1 + 5;
    private static final UUID SIZING_ID = new UUID(0, 0);
    private static final Instant MAXIMUM_TIMESTAMP = Instant.ofEpochMilli(Long.MAX_VALUE);

    public static WebhookEvent create(WebhookEvent sourceWebhookEvent, UUID replayCommandId, int replayCount) {
        return builder(sourceWebhookEvent, replayCommandId, replayCount).build();
    }

    private static WebhookEvent.Builder builder(WebhookEvent sourceWebhookEvent, UUID replayCommandId, int replayCount) {
        return WebhookEvent
                .newBuilder(sourceWebhookEvent)
                .setReplayCount(replayCount)
                .setReplayCommandId(replayCommandId.toString())
                .setGenerationStartAttemptCount(sourceWebhookEvent.getDeliveryAttemptCount())
                .setRetryCount(0)
                .setNextEligibleAt(null);
    }

    public static int maximumDatumSize(WebhookEvent sourceWebhookEvent, int maximumAttempts) {
        if (sourceWebhookEvent.getReplayCount() == Integer.MAX_VALUE) {
            return 0;
        }
        // Retry and terminal envelopes can carry a timestamp and a wider cumulative count.
        int maximumAttemptCount = Math.clamp((long) sourceWebhookEvent.getDeliveryAttemptCount() + maximumAttempts, 0, Integer.MAX_VALUE);
        int nextReplayCount = sourceWebhookEvent.getReplayCount() + 1;
        WebhookEvent replayWebhookEvent = builder(sourceWebhookEvent, SIZING_ID, nextReplayCount).setNextEligibleAt(MAXIMUM_TIMESTAMP).setDeliveryAttemptCount(maximumAttemptCount).build();
        // The attempt has no payload but repeats the event type and carries bounded JSON details.
        DeliveryAttempt deliveryAttempt = DeliveryAttemptRecord
                .builder(replayWebhookEvent, SIZING_ID)
                .setOutcome(DeliveryOutcome.RETRYABLE_FAILURE)
                .setHttpStatus(Integer.MAX_VALUE)
                .setLatencyMs(Long.MAX_VALUE)
                .setAttemptedAt(MAXIMUM_TIMESTAMP)
                .setDetails(ByteBuffer.allocate(DeliveryAttemptRecord.MAXIMUM_DETAILS_BYTES))
                .setRetryCount(maximumAttempts - 1)
                .setDeadLettered(true)
                .build();
        return Math.max(datumSize(replayWebhookEvent), datumSize(deliveryAttempt));
    }

    private static <T extends SpecificRecordBase> int datumSize(T record) {
        ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
        BinaryEncoder binaryEncoder = EncoderFactory.get().binaryEncoder(byteArrayOutputStream, null);
        try {
            new SpecificDatumWriter<T>(record.getSchema()).write(record, binaryEncoder);
            binaryEncoder.flush();
            return byteArrayOutputStream.size();
        } catch (IOException exception) {
            throw new IllegalStateException("Replay datum sizing failed");
        }
    }

    public static boolean fitsKafka(int datumSize) {
        return datumSize > 0 && datumSize <= KAFKA_REQUEST_BYTES - KAFKA_OVERHEAD_BYTES;
    }
}
