package gregor.entity;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record EndpointProbeClaim(String eventId, int replayCount, int attemptNumber, UUID claimToken, Instant expiresAt) {

    public boolean hasSameLogicalAttempt(EndpointProbeClaim endpointProbeClaim) {
        return Objects.equals(this.eventId, endpointProbeClaim.eventId()) && this.replayCount == endpointProbeClaim.replayCount() && this.attemptNumber == endpointProbeClaim.attemptNumber();
    }
}
