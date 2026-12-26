package gregor.service;

import gregor.avro.WebhookEvent;
import gregor.component.UuidParser;
import gregor.component.WebhookDeferralRecorder;
import gregor.component.WebhookEventPublisher;
import gregor.dto.DeferralReason;
import gregor.dto.DeferralTarget;
import gregor.dto.RetryPublication;
import gregor.dto.RetryTier;
import gregor.dto.WebhookDeferral;
import gregor.dto.WebhookRouteMessage;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleTransition;
import gregor.exception.CircuitBreakerReadInterruptedException;
import gregor.exception.EndpointLifecycleReadInterruptedException;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointLifecycleRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

@Service
@RequiredArgsConstructor
public class WebhookDeferralService {

    private static final Duration ENDPOINT_DISABLED_DELAY = Duration.ofMinutes(10);
    private static final Duration LIFECYCLE_UNCONFIRMED_DELAY = Duration.ofMinutes(1);

    private final EndpointLifecycleRepository endpointLifecycleRepository;
    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository;
    private final EndpointProbeClaimService endpointProbeClaimService;
    private final WebhookEventPublisher webhookEventPublisher;
    private final WebhookDeferralRecorder webhookDeferralRecorder;
    private final Clock clock;

    public Optional<WebhookDeferral> planDeferral(WebhookRouteMessage webhookRouteMessage) {
        WebhookEvent webhookEvent = webhookRouteMessage.webhookEvent();
        Instant decidedAt = this.clock.instant();
        Optional<EndpointHealthKey> parsedEndpointHealthKey = parseEndpointHealthKey(webhookEvent);
        if (parsedEndpointHealthKey.isEmpty()) {
            requireNotInterrupted(CircuitBreakerReadInterruptedException::new);
            this.webhookDeferralRecorder.recordUnreadableState(webhookEvent);
            return Optional.empty();
        }
        EndpointHealthKey endpointHealthKey = parsedEndpointHealthKey.get();
        return this.planLifecycleDeferral(webhookEvent, endpointHealthKey, decidedAt).or(() -> this.planCircuitBreakerDeferral(webhookEvent, endpointHealthKey, decidedAt));
    }

    public void publishDeferral(WebhookDeferral webhookDeferral) {
        RetryPublication retryPublication = webhookDeferral.retryPublication();
        try {
            this.webhookEventPublisher.publish(retryPublication.topic(), retryPublication.webhookEvent());
        } catch (RuntimeException exception) {
            throw new IllegalStateException("Deferral publication failed [topic=" + retryPublication.topic() + "]");
        }
        this.webhookDeferralRecorder.recordDeferral(webhookDeferral);
    }

    private Optional<WebhookDeferral> planLifecycleDeferral(WebhookEvent webhookEvent, EndpointHealthKey endpointHealthKey, Instant decidedAt) {
        boolean deliveryPermitted;
        try {
            deliveryPermitted = this.endpointLifecycleRepository.findCurrent(endpointHealthKey).map(EndpointLifecycleTransition::toState).map(EndpointLifecyclePolicy::permitsDelivery).orElse(true);
        } catch (RuntimeException exception) {
            requireNotInterrupted(EndpointLifecycleReadInterruptedException::new);
            this.webhookDeferralRecorder.recordUnconfirmedLifecycle(webhookEvent);
            return Optional.of(createDeferral(DeferralReason.LIFECYCLE_UNCONFIRMED, webhookEvent, new DeferralTarget(decidedAt, decidedAt.plus(LIFECYCLE_UNCONFIRMED_DELAY))));
        }
        requireNotInterrupted(EndpointLifecycleReadInterruptedException::new);
        return deliveryPermitted ? Optional.empty() : Optional.of(createDeferral(DeferralReason.ENDPOINT_DISABLED, webhookEvent, new DeferralTarget(decidedAt, decidedAt.plus(ENDPOINT_DISABLED_DELAY))));
    }

    private Optional<WebhookDeferral> planCircuitBreakerDeferral(WebhookEvent webhookEvent, EndpointHealthKey endpointHealthKey, Instant decidedAt) {
        return this.readEndpointCircuitBreaker(webhookEvent, endpointHealthKey).flatMap(endpointCircuitBreaker -> this.findDeferralTarget(webhookEvent, endpointCircuitBreaker, decidedAt)).map(deferralTarget -> createDeferral(DeferralReason.CIRCUIT_BREAKER, webhookEvent, deferralTarget));
    }

    private static Optional<EndpointHealthKey> parseEndpointHealthKey(WebhookEvent webhookEvent) {
        try {
            return Optional.of(new EndpointHealthKey(UuidParser.parse(webhookEvent.getTenantId(), "Webhook envelope tenant ID must be a UUID"), UuidParser.parse(webhookEvent.getEndpointId(), "Webhook envelope endpoint ID must be a UUID")));
        } catch (IllegalArgumentException exception) {
            return Optional.empty();
        }
    }

    private Optional<EndpointCircuitBreaker> readEndpointCircuitBreaker(WebhookEvent webhookEvent, EndpointHealthKey endpointHealthKey) {
        Optional<EndpointCircuitBreaker> endpointCircuitBreaker;
        try {
            endpointCircuitBreaker = this.endpointCircuitBreakerRepository.findCurrentByKey(endpointHealthKey);
        } catch (RuntimeException exception) {
            requireNotInterrupted(CircuitBreakerReadInterruptedException::new);
            this.webhookDeferralRecorder.recordUnreadableState(webhookEvent);
            return Optional.empty();
        }
        requireNotInterrupted(CircuitBreakerReadInterruptedException::new);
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
    private static void requireNotInterrupted(Supplier<RuntimeException> interruptedExceptionSupplier) {
        if (Thread.currentThread().isInterrupted()) {
            throw interruptedExceptionSupplier.get();
        }
    }

    private static WebhookDeferral createDeferral(DeferralReason deferralReason, WebhookEvent webhookEvent, DeferralTarget deferralTarget) {
        return new WebhookDeferral(deferralReason, createRetryPublication(webhookEvent, deferralTarget));
    }

    private static RetryPublication createRetryPublication(WebhookEvent webhookEvent, DeferralTarget deferralTarget) {
        Duration remainingTime = Duration.between(deferralTarget.decidedAt(), deferralTarget.deferredUntil());
        return RetryTier.ORDERED.reversed().stream().filter(retryTier -> retryTier.retryDelay().compareTo(remainingTime) <= 0).findFirst().map(retryTier -> createPublication(webhookEvent, retryTier, deferralTarget.decidedAt().plus(retryTier.retryDelay()).truncatedTo(ChronoUnit.MILLIS))).orElseGet(() -> createPublication(webhookEvent, RetryTier.ORDERED.getFirst(), deferralTarget.deferredUntil()));
    }

    private static RetryPublication createPublication(WebhookEvent webhookEvent, RetryTier retryTier, Instant nextEligibleAt) {
        return new RetryPublication(retryTier.topic(), WebhookEvent.newBuilder(webhookEvent).setNextEligibleAt(nextEligibleAt).build());
    }
}
