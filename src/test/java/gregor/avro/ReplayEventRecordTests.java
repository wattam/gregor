package gregor.avro;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;

class ReplayEventRecordTests {

    private static final String COMMAND_ID = "11111111-1111-4111-8111-111111111111";
    private static final Instant MAXIMUM_TIMESTAMP = Instant.ofEpochMilli(Long.MAX_VALUE);

    @ParameterizedTest
    @CsvSource({
            "4, 0, 8, 1, 3",
            "59, 62, 63, 63, 4096",
            "60, 63, 64, 64, 4096",
            "60, 63, 64, 64, 0",
            "8188, 8191, 8192, 8192, 8192",
            "2147483643, 2147483646, 2147483647, 2147483647, 3",
            "2147483646, 2147483646, 2147483647, 2147483647, 4096"
    })
    void boundsFlushedReplayRetryTerminalAndAuditDatums(int attempts, int generation, int lastAttempt, int nextGeneration, int payloadSize) throws IOException {
        WebhookEvent sourceWebhookEvent = WebhookEvent
                .newBuilder(WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, generation, null))
                .setDeliveryAttemptCount(attempts)
                .setPayload(ByteBuffer.allocate(payloadSize))
                .build();
        WebhookEvent replayWebhookEvent = WebhookEvent.newBuilder(sourceWebhookEvent).setReplayCommandId(COMMAND_ID).setReplayCount(nextGeneration).setGenerationStartAttemptCount(attempts).setRetryCount(0).build();
        WebhookEvent retryWebhookEvent = WebhookEvent.newBuilder(replayWebhookEvent).setNextEligibleAt(MAXIMUM_TIMESTAMP).setDeliveryAttemptCount(attempts + 1).setRetryCount(1).build();
        WebhookEvent terminalWebhookEvent = WebhookEvent.newBuilder(retryWebhookEvent).setDeliveryAttemptCount(lastAttempt).setRetryCount(3).build();
        DeliveryAttempt deliveryAttempt = new DeliveryAttempt(
                "22222222-2222-4222-8222-222222222222",
                WebhookEnvelopeFixtures.EVENT_ID,
                WebhookEnvelopeFixtures.TENANT_ID,
                WebhookEnvelopeFixtures.ENDPOINT_ID,
                WebhookEnvelopeFixtures.EVENT_TYPE,
                lastAttempt,
                DeliveryOutcome.RETRYABLE_FAILURE,
                Integer.MAX_VALUE,
                Long.MAX_VALUE,
                MAXIMUM_TIMESTAMP,
                new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "X".repeat(128)),
                3,
                nextGeneration,
                true,
                attempts
        );
        int replaySize = WebhookEnvelopeFixtures.writeDatum(replayWebhookEvent).length;
        int retrySize = WebhookEnvelopeFixtures.writeDatum(retryWebhookEvent).length;
        int terminalSize = WebhookEnvelopeFixtures.writeDatum(terminalWebhookEvent).length;
        int auditSize = WebhookEnvelopeFixtures.writeDatum(deliveryAttempt).length;
        DeliveryAttempt emptyDeliveryAttempt = DeliveryAttempt.newBuilder(deliveryAttempt).setDetails(null).build();
        Assertions.assertThat(auditSize - WebhookEnvelopeFixtures.writeDatum(emptyDeliveryAttempt).length).isEqualTo(132);
        Assertions.assertThat(ReplayEventRecord.maximumDatumSize(sourceWebhookEvent, 4)).isEqualTo(Math.max(Math.max(replaySize, retrySize), Math.max(terminalSize, auditSize)));
    }

    @Test
    void cannotSizeAGenerationBeyondTheIntegerLimit() {
        WebhookEvent webhookEvent = WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, Integer.MAX_VALUE, null);
        Assertions.assertThat(ReplayEventRecord.maximumDatumSize(webhookEvent, 4)).isZero();
    }
}
