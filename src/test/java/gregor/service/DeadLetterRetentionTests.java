package gregor.service;

import gregor.config.properties.KafkaTopicProperties;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

class DeadLetterRetentionTests {

    @Test
    void keepsTheExactFractionalDeadlineAndReturnsNoTtlAtEquality() {
        Instant deadLetteredAt = Instant.parse("2026-01-01T12:00:00.123Z");
        Instant expiresAt = Instant.parse("2026-01-01T12:00:00.124500Z");
        Duration retention = Duration.ofNanos(1_500_000);
        DeadLetterRetention beforeDeadline = retentionAt(expiresAt.minusNanos(1), retention);
        DeadLetterRetention atDeadline = retentionAt(expiresAt, retention);

        Assertions.assertThat(beforeDeadline.deadline(deadLetteredAt)).isEqualTo(expiresAt);
        Assertions.assertThat(beforeDeadline.isRetained(expiresAt)).isTrue();
        Assertions.assertThat(beforeDeadline.ttlSeconds(expiresAt)).hasValue(4);
        Assertions.assertThat(atDeadline.isRetained(expiresAt)).isFalse();
        Assertions.assertThat(atDeadline.ttlSeconds(expiresAt)).isEmpty();
        Assertions.assertThat(atDeadline.ttlSeconds(expiresAt.minusNanos(1))).isEmpty();
    }

    @Test
    void roundsUpAndBudgetsForWholeSecondsAndBothClockOffsets() {
        Instant applicationInsertTime = Instant.parse("2026-01-01T12:00:00.999999999Z");
        Instant lastApplicationReadTime = Instant.parse("2026-01-01T12:00:03.000000000Z");
        Instant expiresAt = lastApplicationReadTime.plusNanos(1);
        DeadLetterRetention atInsert = retentionAt(applicationInsertTime, Duration.ofDays(30));
        int ttl = atInsert.ttlSeconds(expiresAt).orElseThrow();

        Assertions.assertThat(ttl).isEqualTo(6);
        long earliestCoordinatorExpiry = applicationInsertTime.minusSeconds(1).getEpochSecond() + ttl;
        long latestCoordinatorRead = lastApplicationReadTime.plusSeconds(1).getEpochSecond();
        Assertions.assertThat(earliestCoordinatorExpiry).isGreaterThan(latestCoordinatorRead);
        Assertions.assertThat(atInsert.ttlSeconds(applicationInsertTime.plusSeconds(2))).hasValue(5);
    }

    @Test
    void rejectsTtlBeyondTheDurationAndLegacyExpiryCaps() {
        Instant earlyTime = Instant.parse("2000-01-01T00:00:00Z");
        Assertions.assertThat(retentionAt(earlyTime, Duration.ofSeconds(630_719_997)).ttlSeconds(earlyTime.plusSeconds(630_719_997))).hasValue(630_720_000);
        Assertions.assertThatThrownBy(() -> retentionAt(earlyTime, Duration.ofSeconds(630_719_997).plusNanos(1))).hasMessage("Unsupported dead-letter retention for Cassandra TTL").hasNoCause();
        Instant nearLegacyCap = Instant.parse("2038-01-19T03:14:01Z");
        DeadLetterRetention atCap = retentionAt(nearLegacyCap, Duration.ofMillis(1));
        Assertions.assertThat(atCap.ttlSeconds(nearLegacyCap.plusMillis(1))).hasValue(4);
        Assertions.assertThatThrownBy(() -> atCap.ttlSeconds(nearLegacyCap.plusSeconds(1).plusNanos(1))).hasMessage("Dead-letter timestamp exceeds Cassandra TTL range").hasNoCause();
        Assertions.assertThatThrownBy(() -> retentionAt(nearLegacyCap.plusSeconds(1), Duration.ofMillis(1))).hasMessage("Unsupported dead-letter retention for Cassandra TTL").hasNoCause();
    }

    private static DeadLetterRetention retentionAt(Instant now, Duration retention) {
        return new DeadLetterRetention(Clock.fixed(now, ZoneOffset.UTC), new KafkaTopicProperties(12, 1, Duration.ofDays(7), retention));
    }
}
