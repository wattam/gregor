package gregor.entity;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class EndpointProbeClaimFixtures {

    // Each number gives a different logical attempt and a different token.
    public static EndpointProbeClaim claim(int claimNumber, Instant expiresAt) {
        return new EndpointProbeClaim(new UUID(0L, claimNumber).toString(), 0, 1, new UUID(1L, claimNumber), expiresAt);
    }
}
