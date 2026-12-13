package gregor.component;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.UUID;

class DeadLetterOccurrenceIdsTests {

    private static final UUID EVENT_ID = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");

    @Test
    void usesTheFirstFourSha256BytesAndReadsTheHighBitsFromTheOccurrence() {
        Assertions.assertThat(DeadLetterOccurrenceIds.bucketForEvent(EVENT_ID)).isEqualTo(0xa8faed6a);
        Assertions.assertThat(DeadLetterOccurrenceIds.bucketForOccurrence(UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff"))).isEqualTo(0xa8faed6a);
    }

    @Test
    void generatesASeparateOccurrenceIdInTheExpectedBucket() {
        DeadLetterOccurrenceIds deadLetterOccurrenceIds = new DeadLetterOccurrenceIds();
        UUID occurrenceId = deadLetterOccurrenceIds.create(EVENT_ID);
        Assertions.assertThat(occurrenceId).isNotEqualTo(deadLetterOccurrenceIds.create(EVENT_ID));
        Assertions.assertThat(occurrenceId.getMostSignificantBits() >>> 32).isEqualTo(0xa8faed6aL);
        Assertions.assertThat(occurrenceId.version()).isEqualTo(4);
        Assertions.assertThat(occurrenceId.variant()).isEqualTo(2);
    }
}
