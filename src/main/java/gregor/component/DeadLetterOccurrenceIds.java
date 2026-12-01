package gregor.component;

import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.UUID;

@Component
public class DeadLetterOccurrenceIds {

    public static int bucketForEvent(UUID eventId) {
        try {
            byte[] uuidBytes = ByteBuffer.allocate(2 * Long.BYTES).putLong(eventId.getMostSignificantBits()).putLong(eventId.getLeastSignificantBits()).array();
            return ByteBuffer.wrap(MessageDigest.getInstance("SHA-256").digest(uuidBytes)).getInt();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    public static int bucketForOccurrence(UUID occurrenceId) {
        return (int) (occurrenceId.getMostSignificantBits() >>> Integer.SIZE);
    }

    public UUID create(UUID eventId) {
        long bucketBits = (long) bucketForEvent(eventId) << Integer.SIZE;
        UUID occurrenceId;
        do {
            UUID randomId = UUID.randomUUID();
            occurrenceId = new UUID(bucketBits | (randomId.getMostSignificantBits() & 0xffff_ffffL), randomId.getLeastSignificantBits());
        } while (Objects.equals(occurrenceId, eventId));
        return occurrenceId;
    }
}
