package gregor.service;

import gregor.config.properties.KafkaTopicProperties;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.OptionalInt;

@Component
public class DeadLetterRetention {

    private static final long MAXIMUM_TTL_SECONDS = 630_720_000L;
    private static final long MAXIMUM_EXPIRY_EPOCH_SECOND = 2_147_483_646L;
    private static final String TIMESTAMP_OUT_OF_RANGE = "Dead-letter timestamp exceeds Cassandra TTL range";

    private final Clock clock;
    private final Duration retention;

    public DeadLetterRetention(Clock clock, KafkaTopicProperties kafkaTopicProperties) {
        this.clock = clock;
        this.retention = kafkaTopicProperties.deadLetterRetention();
        try {
            if (this.retention.compareTo(Duration.ofMillis(1)) < 0) {
                throw new IllegalArgumentException();
            }
            checkedTtlSeconds(clock.instant(), this.retention);
        } catch (IllegalArgumentException | ArithmeticException exception) {
            throw new IllegalArgumentException("Unsupported dead-letter retention for Cassandra TTL");
        }
    }

    public Instant deadline(Instant deadLetteredAt) {
        try {
            return deadLetteredAt.plus(this.retention);
        } catch (DateTimeException | ArithmeticException exception) {
            throw new IllegalArgumentException(TIMESTAMP_OUT_OF_RANGE);
        }
    }

    public boolean isRetained(Instant expiresAt) {
        return this.clock.instant().isBefore(expiresAt);
    }

    public OptionalInt ttlSeconds(Instant expiresAt) {
        Instant now = this.clock.instant();
        Duration remaining = Duration.between(now, expiresAt);
        if (remaining.isNegative() || remaining.isZero()) {
            return OptionalInt.empty();
        }
        try {
            return OptionalInt.of(checkedTtlSeconds(now, remaining));
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException(TIMESTAMP_OUT_OF_RANGE);
        }
    }

    private static int checkedTtlSeconds(Instant now, Duration remaining) {
        // Pad for Cassandra's whole-second truncation and a two-second swing in clock offset.
        long ttlSeconds = Math.addExact(remaining.getSeconds(), remaining.getNano() == 0 ? 3L : 4L);
        if (ttlSeconds > MAXIMUM_TTL_SECONDS || Math.addExact(now.getEpochSecond(), ttlSeconds + 1) > MAXIMUM_EXPIRY_EPOCH_SECOND) {
            throw new IllegalArgumentException(TIMESTAMP_OUT_OF_RANGE);
        }
        return Math.toIntExact(ttlSeconds);
    }
}
