package gregor.service;

import gregor.avro.WebhookEvent;
import gregor.component.UuidParser;
import gregor.component.WebhookDeferralRecorder;
import gregor.component.WebhookEventPublisher;
import gregor.dto.DeferralTarget;
import gregor.dto.RetryPublication;
import gregor.dto.RetryTier;
import gregor.dto.WebhookRouteMessage;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointHealthKey;
import gregor.exception.CircuitBreakerReadInterruptedException;
import gregor.repository.EndpointCircuitBreakerRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;

@Service
@RequiredArgsConstructor
public class WebhookDeferralService {

    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository;
    private final EndpointProbeClaimService endpointProbeClaimService;
    private final WebhookEventPublisher webhookEventPublisher;
    private final WebhookDeferralRecorder webhookDeferralRecorder;
    private final Clock clock;

    public Optional<RetryPublication> planDeferral(WebhookRouteMessage webhookRouteMessage) {
        WebhookEvent webhookEvent = webhookRouteMessage.webhookEvent();
        Instant decidedAt = this.clock.instant();
        return this.readEndpointCircuitBreaker(webhookEvent).flatMap(endpointCircuitBreaker -> this.findDeferralTarget(webhookEvent, endpointCircuitBreaker, decidedAt)).map(deferralTarget -> createDeferral(webhookEvent, deferralTarget));
    }

    public void publishDeferral(RetryPublication retryPublication) {
        try {
            this.webhookEventPublisher.publish(retryPublication.topic(), retryPublication.webhookEvent());
        } catch (RuntimeException exception) {
            throw new IllegalStateException("Deferral publication failed [topic=" + retryPublication.topic() + "]");
        }
        this.webhookDeferralRecorder.recordDeferral(retryPublication);
    }

    private Optional<EndpointCircuitBreaker> readEndpointCircuitBreaker(WebhookEvent webhookEvent) {
        Optional<EndpointCircuitBreaker> endpointCircuitBreaker;
        try {
            EndpointHealthKey endpointHealthKey = new EndpointHealthKey(
                    UuidParser.parse(webhookEvent.getTenantId(), "Webhook envelope tenant ID must be a UUID"),
                    UuidParser.parse(webhookEvent.getEndpointId(), "Webhook envelope endpoint ID must be a UUID")
            );
            endpointCircuitBreaker = this.endpointCircuitBreakerRepository.findCurrentByKey(endpointHealthKey);
        } catch (RuntimeException exception) {
            requireNotInterrupted();
            this.webhookDeferralRecorder.recordUnreadableState(webhookEvent);
            return Optional.empty();
        }
        requireNotInterrupted();
        return endpointCircuitBreaker;
    }

    private Optional<DeferralTarget> findDeferralTarget(WebhookEvent webhookEvent, EndpointCircuitBreaker endpointCircuitBreaker, Instant decidedAt) {
        return switch (EndpointCircuitBreakerPolicy.effectiveState(endpointCircuitBreaker, decidedAt)) {
            case CLOSED -> Optional.empty();
            case OPEN -> Optional.of(new DeferralTarget(decidedAt, Objects.requireNonNull(endpointCircuitBreaker.openUntil())));
            case HALF_OPEN -> this.endpointProbeClaimService.claim(endpointCircuitBreaker.endpointHealthKey(), webhookEvent);
        };
    }

    // The driver can return a row after an interruption. Only the thread flag shows it.
    private static void requireNotInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CircuitBreakerReadInterruptedException();
        }
    }

    private static RetryPublication createDeferral(WebhookEvent webhookEvent, DeferralTarget deferralTarget) {
        Duration remainingTime = Duration.between(deferralTarget.decidedAt(), deferralTarget.deferredUntil());
        return RetryTier.ORDERED
                .reversed()
                .stream()
                .filter(retryTier -> retryTier.retryDelay().compareTo(remainingTime) <= 0)
                .findFirst()
                .map(retryTier -> createPublication(webhookEvent, retryTier, deferralTarget.decidedAt().plus(retryTier.retryDelay()).truncatedTo(ChronoUnit.MILLIS)))
                .orElseGet(() -> createPublication(webhookEvent, RetryTier.ORDERED.getFirst(), deferralTarget.deferredUntil()));
    }

    private static RetryPublication createPublication(WebhookEvent webhookEvent, RetryTier retryTier, Instant nextEligibleAt) {
        return new RetryPublication(retryTier.topic(), WebhookEvent.newBuilder(webhookEvent).setNextEligibleAt(nextEligibleAt).build());
    }
}
