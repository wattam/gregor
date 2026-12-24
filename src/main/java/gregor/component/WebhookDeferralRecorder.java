package gregor.component;

import gregor.avro.WebhookEvent;
import gregor.dto.RetryPublication;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

// Recording is best effort. A failure must not fail or repeat delivery processing.
@Slf4j
@Component
@RequiredArgsConstructor
public class WebhookDeferralRecorder {

    private final MeterRegistry meterRegistry;

    public void recordDeferral(RetryPublication retryPublication) {
        WebhookEvent webhookEvent = retryPublication.webhookEvent();
        BestEffortRecording.record(
                () -> log.info(
                        "Webhook delivery deferred [eventId={}] [tenantId={}] [endpointId={}] [retryCount={}] [replayCount={}] [topic={}] [nextEligibleAt={}]",
                        webhookEvent.getEventId(),
                        webhookEvent.getTenantId(),
                        webhookEvent.getEndpointId(),
                        webhookEvent.getRetryCount(),
                        webhookEvent.getReplayCount(),
                        retryPublication.topic(),
                        webhookEvent.getNextEligibleAt()
                ),
                () -> this.meterRegistry.counter("gregor.webhook.delivery.deferrals", "topic", retryPublication.topic()).increment(),
                () -> log.warn("Webhook delivery deferral metric was not recorded")
        );
    }

    public void recordUnreadableState(WebhookEvent webhookEvent) {
        BestEffortRecording.writeLog(() -> log.warn(
                "Endpoint circuit breaker state is unreadable, delivering as CLOSED [eventId={}] [tenantId={}] [endpointId={}]",
                webhookEvent.getEventId(),
                webhookEvent.getTenantId(),
                webhookEvent.getEndpointId()
        ));
    }
}
