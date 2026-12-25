package gregor.service;

import gregor.entity.EndpointProbeClaim;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointProbeClaimPolicy {

    private static final Duration HOLD_MARGIN = Duration.ofSeconds(5);
    private static final Duration SEND_MARGIN = Duration.ofSeconds(1);

    public static Duration hold(Duration cooldown, Duration responseTimeout) {
        Duration minimumHold = responseTimeout.plus(HOLD_MARGIN);
        return cooldown.compareTo(minimumHold) > 0 ? cooldown : minimumHold;
    }

    public static Instant expiresAt(Instant readAt, Duration hold) {
        return readAt.plus(hold).truncatedTo(ChronoUnit.MILLIS);
    }

    public static Optional<EndpointProbeClaim> findByToken(List<EndpointProbeClaim> endpointProbeClaims, UUID claimToken) {
        return endpointProbeClaims.stream().filter(endpointProbeClaim -> Objects.equals(endpointProbeClaim.claimToken(), claimToken)).findFirst();
    }

    public static Optional<Instant> findBlockedUntil(List<EndpointProbeClaim> storedEndpointProbeClaims, EndpointProbeClaim newEndpointProbeClaim, Instant readAt, int maximumProbes) {
        List<EndpointProbeClaim> unexpiredEndpointProbeClaims = findUnexpired(storedEndpointProbeClaims, readAt);
        Optional<Instant> duplicateExpiresAt = unexpiredEndpointProbeClaims.stream().filter(newEndpointProbeClaim::hasSameLogicalAttempt).map(EndpointProbeClaim::expiresAt).findFirst();
        if (duplicateExpiresAt.isPresent()) {
            return duplicateExpiresAt;
        }
        int excessClaims = unexpiredEndpointProbeClaims.size() - maximumProbes;
        if (excessClaims < 0) {
            return Optional.empty();
        }
        // A lowered limit can require several claims to expire before a slot is free.
        return unexpiredEndpointProbeClaims.stream().map(EndpointProbeClaim::expiresAt).sorted().skip(excessClaims).findFirst();
    }

    public static List<EndpointProbeClaim> addClaim(List<EndpointProbeClaim> storedEndpointProbeClaims, EndpointProbeClaim newEndpointProbeClaim, Instant readAt) {
        return Stream.concat(findUnexpired(storedEndpointProbeClaims, readAt).stream(), Stream.of(newEndpointProbeClaim)).toList();
    }

    public static boolean hasSendMargin(EndpointProbeClaim endpointProbeClaim, Duration responseTimeout, Instant checkedAt) {
        return Duration.between(checkedAt, endpointProbeClaim.expiresAt()).compareTo(responseTimeout.plus(SEND_MARGIN)) >= 0;
    }

    private static List<EndpointProbeClaim> findUnexpired(List<EndpointProbeClaim> endpointProbeClaims, Instant readAt) {
        return endpointProbeClaims.stream().filter(endpointProbeClaim -> readAt.isBefore(endpointProbeClaim.expiresAt())).toList();
    }
}
