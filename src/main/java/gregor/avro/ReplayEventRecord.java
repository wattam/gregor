package gregor.avro;

import com.google.common.io.CountingOutputStream;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.UUID;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class ReplayEventRecord {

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
        CountingOutputStream countingOutputStream = new CountingOutputStream(OutputStream.nullOutputStream());
        BinaryEncoder binaryEncoder = EncoderFactory.get().binaryEncoder(countingOutputStream, null);
        try {
            new SpecificDatumWriter<T>(record.getSchema()).write(record, binaryEncoder);
            binaryEncoder.flush();
            return Math.toIntExact(countingOutputStream.getCount());
        } catch (IOException exception) {
            throw new IllegalStateException("Replay datum sizing failed");
        }
    }
}
