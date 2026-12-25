package gregor.service;

import gregor.avro.WebhookEvent;
import gregor.component.EndpointProbeRecorder;
import gregor.config.properties.CircuitBreakerProperties;
import gregor.config.properties.WebhookProperties;
import gregor.dto.DeferralTarget;
import gregor.dto.RetryTier;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointProbeClaim;
import gregor.exception.ProbeClaimInterruptedException;
import gregor.repository.EndpointCircuitBreakerRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class EndpointProbeClaimService {

    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository;
    private final EndpointProbeRecorder endpointProbeRecorder;
    private final CircuitBreakerProperties circuitBreakerProperties;
    private final WebhookProperties webhookProperties;
    private final Clock clock;

    // An empty result means that the event can be delivered.
    public Optional<DeferralTarget> claim(EndpointHealthKey endpointHealthKey, WebhookEvent webhookEvent) {
        UUID claimToken = UUID.randomUUID();
        for (int claimCycle = 0; claimCycle < EndpointHealthService.MAXIMUM_UPDATE_ATTEMPTS; claimCycle++) {
            requireNotInterrupted();
            EndpointCircuitBreaker storedEndpointCircuitBreaker;
            try {
                storedEndpointCircuitBreaker = this.endpointCircuitBreakerRepository.findByKey(endpointHealthKey).orElse(null);
            } catch (RuntimeException exception) {
                return this.deferUnconfirmedClaim(webhookEvent);
            }
            requireNotInterrupted();
            Instant readAt = this.clock.instant();
            CircuitBreakerState circuitBreakerState = EndpointCircuitBreakerPolicy.effectiveState(storedEndpointCircuitBreaker, readAt);
            if (Objects.isNull(storedEndpointCircuitBreaker) || Objects.equals(circuitBreakerState, CircuitBreakerState.CLOSED)) {
                return Optional.empty();
            }
            if (Objects.equals(circuitBreakerState, CircuitBreakerState.OPEN)) {
                return Optional.of(new DeferralTarget(readAt, Objects.requireNonNull(storedEndpointCircuitBreaker.openUntil())));
            }
            List<EndpointProbeClaim> storedEndpointProbeClaims = storedEndpointCircuitBreaker.probeClaims();
            // The token shows that an earlier write with an unknown result was applied.
            Optional<EndpointProbeClaim> ownEndpointProbeClaim = EndpointProbeClaimPolicy.findByToken(storedEndpointProbeClaims, claimToken);
            if (ownEndpointProbeClaim.isPresent()) {
                return this.confirmClaim(webhookEvent, ownEndpointProbeClaim.get());
            }
            EndpointProbeClaim newEndpointProbeClaim = this.createClaim(webhookEvent, claimToken, readAt);
            Optional<Instant> blockedUntil = EndpointProbeClaimPolicy.findBlockedUntil(storedEndpointProbeClaims, newEndpointProbeClaim, readAt, this.circuitBreakerProperties.halfOpenMaximumProbes());
            if (blockedUntil.isPresent()) {
                return Optional.of(new DeferralTarget(readAt, blockedUntil.get()));
            }
            EndpointCircuitBreaker claimedEndpointCircuitBreaker = storedEndpointCircuitBreaker
                    .withRevision(storedEndpointCircuitBreaker.revision() + 1L)
                    .withProbeClaims(EndpointProbeClaimPolicy.addClaim(storedEndpointProbeClaims, newEndpointProbeClaim, readAt));
            if (this.endpointCircuitBreakerRepository.replace(claimedEndpointCircuitBreaker, storedEndpointCircuitBreaker.revision())) {
                return this.confirmClaim(webhookEvent, newEndpointProbeClaim);
            }
        }
        return this.deferUnconfirmedClaim(webhookEvent);
    }

    private EndpointProbeClaim createClaim(WebhookEvent webhookEvent, UUID claimToken, Instant readAt) {
        return new EndpointProbeClaim(
                webhookEvent.getEventId(),
                webhookEvent.getReplayCount(),
                webhookEvent.getDeliveryAttemptCount() + 1,
                claimToken,
                EndpointProbeClaimPolicy.expiresAt(readAt, EndpointProbeClaimPolicy.hold(this.circuitBreakerProperties.cooldown(), this.webhookProperties.responseTimeout()))
        );
    }

    private Optional<DeferralTarget> confirmClaim(WebhookEvent webhookEvent, EndpointProbeClaim endpointProbeClaim) {
        this.endpointProbeRecorder.recordConfirmedClaim(webhookEvent);
        Instant checkedAt = this.clock.instant();
        requireNotInterrupted();
        return EndpointProbeClaimPolicy.hasSendMargin(endpointProbeClaim, this.webhookProperties.responseTimeout(), checkedAt) ? Optional.empty() : Optional.of(new DeferralTarget(checkedAt, endpointProbeClaim.expiresAt()));
    }

    private Optional<DeferralTarget> deferUnconfirmedClaim(WebhookEvent webhookEvent) {
        requireNotInterrupted();
        Instant endedAt = this.clock.instant();
        this.endpointProbeRecorder.recordUnconfirmedClaim(webhookEvent);
        return Optional.of(new DeferralTarget(endedAt, endedAt.plus(RetryTier.ORDERED.getFirst().retryDelay())));
    }

    // The repository can return normally after an interruption. Only the thread flag shows it.
    private static void requireNotInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new ProbeClaimInterruptedException();
        }
    }
}
