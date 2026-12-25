package gregor.service;

import gregor.entity.EndpointProbeClaim;
import gregor.entity.EndpointProbeClaimFixtures;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

class EndpointProbeClaimPolicyTests {

    private static final Instant READ_AT = Instant.parse("2026-01-01T12:01:00Z");
    private static final Instant EXPIRES_AT = Instant.parse("2026-01-01T12:02:00Z");
    private static final EndpointProbeClaim NEW_ENDPOINT_PROBE_CLAIM = EndpointProbeClaimFixtures.claim(9, EXPIRES_AT);

    @ParameterizedTest
    @CsvSource({"PT1M, PT5S, PT1M", "PT10.001S, PT5S, PT10.001S", "PT10S, PT5S, PT10S", "PT9.999S, PT5S, PT10S", "PT0.001S, PT5S, PT10S", "PT1M, PT2M, PT2M5S"})
    void holdsForTheLongerOfTheCooldownAndTheResponseTimeoutWithItsMargin(Duration cooldown, Duration responseTimeout, Duration expectedHold) {
        Assertions.assertThat(EndpointProbeClaimPolicy.hold(cooldown, responseTimeout)).isEqualTo(expectedHold);
    }

    @ParameterizedTest
    @CsvSource({"2026-01-01T12:01:00Z, 2026-01-01T12:02:00Z", "2026-01-01T12:01:00.123999999Z, 2026-01-01T12:02:00.123Z"})
    void truncatesTheExpiryToMilliseconds(Instant readAt, Instant expectedExpiresAt) {
        Assertions.assertThat(EndpointProbeClaimPolicy.expiresAt(readAt, Duration.ofMinutes(1))).isEqualTo(expectedExpiresAt);
    }

    @Test
    void findsAClaimOnlyByItsToken() {
        EndpointProbeClaim firstEndpointProbeClaim = EndpointProbeClaimFixtures.claim(1, READ_AT.minusSeconds(1));
        EndpointProbeClaim secondEndpointProbeClaim = EndpointProbeClaimFixtures.claim(2, EXPIRES_AT);
        List<EndpointProbeClaim> endpointProbeClaims = List.of(firstEndpointProbeClaim, secondEndpointProbeClaim);

        Assertions.assertThat(EndpointProbeClaimPolicy.findByToken(endpointProbeClaims, new UUID(1L, 1L))).contains(firstEndpointProbeClaim);
        Assertions.assertThat(EndpointProbeClaimPolicy.findByToken(endpointProbeClaims, new UUID(1L, 2L))).contains(secondEndpointProbeClaim);
        Assertions.assertThat(EndpointProbeClaimPolicy.findByToken(endpointProbeClaims, new UUID(1L, 3L))).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"2026-01-01T12:01:59.999Z, true", "2026-01-01T12:02:00Z, false", "2026-01-01T12:02:00.001Z, false"})
    void occupiesASlotUntilTheExactExpiry(Instant readAt, boolean occupied) {
        List<EndpointProbeClaim> endpointProbeClaims = List.of(EndpointProbeClaimFixtures.claim(1, EXPIRES_AT));

        Assertions.assertThat(EndpointProbeClaimPolicy.findBlockedUntil(endpointProbeClaims, NEW_ENDPOINT_PROBE_CLAIM, readAt, 1)).isEqualTo(occupied ? Optional.of(EXPIRES_AT) : Optional.empty());
    }

    // The stored claims are not in expiry order.
    @ParameterizedTest
    @CsvSource({
            "2026-01-01T12:01:00Z, 1, 2026-01-01T12:01:30Z",
            "2026-01-01T12:01:00Z, 2, 2026-01-01T12:01:20Z",
            "2026-01-01T12:01:00Z, 3, 2026-01-01T12:01:10Z",
            "2026-01-01T12:01:00Z, 4, ",
            "2026-01-01T12:01:10Z, 1, 2026-01-01T12:01:30Z",
            "2026-01-01T12:01:10Z, 2, 2026-01-01T12:01:20Z",
            "2026-01-01T12:01:10Z, 3, "
    })
    void blocksUntilASlotIsFreeUnderTheCurrentLimit(Instant readAt, int maximumProbes, Instant expectedBlockedUntil) {
        List<EndpointProbeClaim> endpointProbeClaims = List.of(
                EndpointProbeClaimFixtures.claim(1, Instant.parse("2026-01-01T12:01:20Z")),
                EndpointProbeClaimFixtures.claim(2, Instant.parse("2026-01-01T12:01:30Z")),
                EndpointProbeClaimFixtures.claim(3, Instant.parse("2026-01-01T12:01:10Z"))
        );

        Assertions.assertThat(EndpointProbeClaimPolicy.findBlockedUntil(endpointProbeClaims, NEW_ENDPOINT_PROBE_CLAIM, readAt, maximumProbes)).isEqualTo(Optional.ofNullable(expectedBlockedUntil));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void blocksADuplicateLogicalAttemptUntilItsOwnClaimExpires(int maximumProbes) {
        EndpointProbeClaim duplicateEndpointProbeClaim = new EndpointProbeClaim("event-1", 2, 5, new UUID(1L, 1L), Instant.parse("2026-01-01T12:01:20Z"));
        List<EndpointProbeClaim> endpointProbeClaims = List.of(duplicateEndpointProbeClaim, EndpointProbeClaimFixtures.claim(2, Instant.parse("2026-01-01T12:01:30Z")));
        EndpointProbeClaim newEndpointProbeClaim = new EndpointProbeClaim("event-1", 2, 5, new UUID(1L, 9L), EXPIRES_AT);

        Assertions.assertThat(EndpointProbeClaimPolicy.findBlockedUntil(endpointProbeClaims, newEndpointProbeClaim, READ_AT, maximumProbes)).contains(Instant.parse("2026-01-01T12:01:20Z"));
        Assertions.assertThat(EndpointProbeClaimPolicy.findBlockedUntil(List.of(duplicateEndpointProbeClaim), newEndpointProbeClaim, Instant.parse("2026-01-01T12:01:20Z"), maximumProbes)).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"event-2, 2, 5", "EVENT-1, 2, 5", "event-1, 1, 5", "event-1, 2, 4"})
    void treatsADifferentEventReplayOrAttemptAsAnotherLogicalAttempt(String eventId, int replayCount, int attemptNumber) {
        List<EndpointProbeClaim> endpointProbeClaims = List.of(new EndpointProbeClaim("event-1", 2, 5, new UUID(1L, 1L), EXPIRES_AT));
        EndpointProbeClaim newEndpointProbeClaim = new EndpointProbeClaim(eventId, replayCount, attemptNumber, new UUID(1L, 9L), EXPIRES_AT);

        Assertions.assertThat(EndpointProbeClaimPolicy.findBlockedUntil(endpointProbeClaims, newEndpointProbeClaim, READ_AT, 2)).isEmpty();
    }

    @Test
    void addsAClaimAfterTheUnexpiredClaimsAndRemovesExpiredClaims() {
        EndpointProbeClaim laterEndpointProbeClaim = EndpointProbeClaimFixtures.claim(1, READ_AT.plusSeconds(30));
        EndpointProbeClaim expiredEndpointProbeClaim = EndpointProbeClaimFixtures.claim(2, READ_AT);
        EndpointProbeClaim earlierEndpointProbeClaim = EndpointProbeClaimFixtures.claim(3, READ_AT.plusMillis(1));

        Assertions.assertThat(EndpointProbeClaimPolicy.addClaim(List.of(laterEndpointProbeClaim, expiredEndpointProbeClaim, earlierEndpointProbeClaim), NEW_ENDPOINT_PROBE_CLAIM, READ_AT))
                .containsExactly(laterEndpointProbeClaim, earlierEndpointProbeClaim, NEW_ENDPOINT_PROBE_CLAIM);
    }

    @ParameterizedTest
    @CsvSource({"2026-01-01T12:01:53.999Z, true", "2026-01-01T12:01:54Z, true", "2026-01-01T12:01:54.001Z, false", "2026-01-01T12:02:00Z, false", "2026-01-01T12:02:01Z, false"})
    void requiresTheResponseTimeoutAndOneSecondBeforeTheExpiry(Instant checkedAt, boolean sendable) {
        Assertions.assertThat(EndpointProbeClaimPolicy.hasSendMargin(NEW_ENDPOINT_PROBE_CLAIM, Duration.ofSeconds(5), checkedAt)).isEqualTo(sendable);
    }
}
