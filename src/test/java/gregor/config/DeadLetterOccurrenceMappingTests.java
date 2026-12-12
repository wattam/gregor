package gregor.config;

import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeadLetterOccurrenceKey;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.time.Instant;
import java.util.UUID;

class DeadLetterOccurrenceMappingTests {

    @Test
    void snapshotsTheCassandraWindowBeforeTheDriverCanReuseIt() {
        DeliveryKey deliveryKey = new DeliveryKey(UUID.randomUUID(), UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"), UUID.randomUUID());
        ByteBuffer byteBuffer = ByteBuffer.wrap(new byte[]{9, 1, 2, 8}, 1, 2);
        DeadLetterOccurrence deadLetterOccurrence = new DeadLetterOccurrence(
                DeadLetterOccurrenceKey.canonical(deliveryKey, 2),
                UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff"),
                null,
                null,
                null,
                null,
                17,
                byteBuffer,
                4,
                180,
                true,
                Instant.EPOCH,
                60L,
                0
        );
        Assertions.assertThat(byteBuffer.position()).isOne();
        Assertions.assertThat(byteBuffer.limit()).isEqualTo(3);
        byteBuffer.put(1, (byte) 42);
        Assertions.assertThat(deadLetterOccurrence.storedWebhookEnvelope()).isEqualTo(new StoredWebhookEnvelope(17, new byte[]{1, 2}));
    }

    @Test
    void preservesTheExactDeadlineAndDoesNotExposeMutableDatumStorageOrPosition() {
        UUID eventId = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        UUID occurrenceId = UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff");
        DeliveryKey deliveryKey = new DeliveryKey(UUID.randomUUID(), eventId, UUID.randomUUID());
        DeadLetterOccurrence occurrence = new DeadLetterOccurrence(
                occurrenceId,
                deliveryKey,
                2,
                new StoredWebhookEnvelope(31, new byte[]{17, 23}),
                4,
                180,
                true,
                Instant.parse("2026-01-01T12:00:00.123Z"),
                Instant.parse("2026-01-31T12:00:00.123456789Z")
        );
        ByteBuffer returnedDatum = occurrence.datumBytes();
        Assertions.assertThat(returnedDatum.remaining()).isEqualTo(2);
        Assertions.assertThat(returnedDatum.get()).isEqualTo((byte) 17);
        Assertions.assertThatThrownBy(() -> returnedDatum.put(0, (byte) 7)).isExactlyInstanceOf(ReadOnlyBufferException.class);
        Assertions.assertThat(occurrence.datumBytes().position()).isZero();
        Assertions.assertThat(occurrence.storedWebhookEnvelope().writerSchemaId()).isEqualTo(31);
        Assertions.assertThat(occurrence.storedWebhookEnvelope().datumBytes()).containsExactly((byte) 17, (byte) 23);
        Assertions.assertThat(occurrence.expiresAt()).isEqualTo(Instant.parse("2026-01-31T12:00:00.123456789Z"));
    }
}
