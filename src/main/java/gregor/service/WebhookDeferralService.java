package gregor.service;

import gregor.avro.WebhookEvent;
import gregor.component.UuidParser;
import gregor.component.WebhookDeferralRecorder;
import gregor.component.WebhookEventPublisher;
import gregor.dto.RetryPublication;
import gregor.dto.RetryTier;
import gregor.dto.WebhookRouteMessage;
import gregor.entity.EndpointHealthKey;
import gregor.exception.CircuitBreakerReadInterruptedException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;

@Service
@RequiredArgsConstructor
public class WebhookDeferralService {

    private final EndpointCircuitBreakerService endpointCircuitBreakerService;
    private final WebhookEventPublisher webhookEventPublisher;
    private final WebhookDeferralRecorder webhookDeferralRecorder;
    private final Clock clock;

    public Optional<RetryPublication> planDeferral(WebhookRouteMessage webhookRouteMessage) {
        WebhookEvent webhookEvent = webhookRouteMessage.webhookEvent();
        Instant decidedAt = this.clock.instant();
        return this.findOpenUntil(webhookEvent, decidedAt).map(openUntil -> createDeferral(webhookEvent, decidedAt, openUntil));
    }

    public void publishDeferral(RetryPublication retryPublication) {
        try {
            this.webhookEventPublisher.publish(retryPublication.topic(), retryPublication.webhookEvent());
        } catch (RuntimeException exception) {
            throw new IllegalStateException("Deferral publication failed [topic=" + retryPublication.topic() + "]");
        }
        this.webhookDeferralRecorder.recordDeferral(retryPublication);
    }

    private Optional<Instant> findOpenUntil(WebhookEvent webhookEvent, Instant decidedAt) {
        Optional<Instant> openUntil;
        try {
            EndpointHealthKey endpointHealthKey = new EndpointHealthKey(
                    UuidParser.parse(webhookEvent.getTenantId(), "Webhook envelope tenant ID must be a UUID"),
                    UuidParser.parse(webhookEvent.getEndpointId(), "Webhook envelope endpoint ID must be a UUID")
            );
            openUntil = this.endpointCircuitBreakerService.findOpenUntil(endpointHealthKey, decidedAt);
        } catch (RuntimeException exception) {
            requireNotInterrupted();
            this.webhookDeferralRecorder.recordUnreadableState(webhookEvent);
            return Optional.empty();
        }
        requireNotInterrupted();
        return openUntil;
    }

    // The driver can return a row after an interruption. Only the thread flag shows it.
    private static void requireNotInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new CircuitBreakerReadInterruptedException();
        }
    }

    private static RetryPublication createDeferral(WebhookEvent webhookEvent, Instant decidedAt, Instant openUntil) {
        Duration remainingCooldown = Duration.between(decidedAt, openUntil);
        return RetryTier.ORDERED
                .reversed()
                .stream()
                .filter(retryTier -> retryTier.retryDelay().compareTo(remainingCooldown) <= 0)
                .findFirst()
                .map(retryTier -> createPublication(webhookEvent, retryTier, decidedAt.plus(retryTier.retryDelay()).truncatedTo(ChronoUnit.MILLIS)))
                .orElseGet(() -> createPublication(webhookEvent, RetryTier.ORDERED.getFirst(), openUntil));
    }

    private static RetryPublication createPublication(WebhookEvent webhookEvent, RetryTier retryTier, Instant nextEligibleAt) {
        return new RetryPublication(retryTier.topic(), WebhookEvent.newBuilder(webhookEvent).setNextEligibleAt(nextEligibleAt).build());
    }
}
