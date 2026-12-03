package gregor.config;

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
    void snapshotsOnlyRemainingDatumBytesAndNeverExposesMutableStorageOrPosition() {
        UUID eventId = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        UUID occurrenceId = UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff");
        ByteBuffer original = ByteBuffer.wrap(new byte[]{99, 17, 23, 99}, 1, 2);
        DeadLetterOccurrence occurrence = new DeadLetterOccurrence(
                new DeadLetterOccurrenceKey(0xa8faed6a, (byte) 0, eventId, 2),
                occurrenceId,
                null,
                null,
                31,
                original,
                Instant.parse("2026-01-01T12:00:00.123Z"),
                1769860800L,
                123456789,
                false
        );
        Assertions.assertThat(original.position()).isEqualTo(1);
        original.put(1, (byte) 42);
        ByteBuffer returnedDatum = occurrence.datumBytes();
        Assertions.assertThat(returnedDatum.remaining()).isEqualTo(2);
        Assertions.assertThat(returnedDatum.get()).isEqualTo((byte) 17);
        Assertions.assertThatThrownBy(() -> returnedDatum.put(0, (byte) 7)).isExactlyInstanceOf(ReadOnlyBufferException.class);
        Assertions.assertThat(occurrence.storedWebhookEnvelope().writerSchemaId()).isEqualTo(31);
        Assertions.assertThat(occurrence.storedWebhookEnvelope().datumBytes()).containsExactly((byte) 17, (byte) 23);
        Assertions.assertThat(occurrence.expiresAt()).isEqualTo(Instant.parse("2026-01-31T12:00:00.123456789Z"));
    }
}
