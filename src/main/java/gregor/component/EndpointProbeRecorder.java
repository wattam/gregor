package gregor.component;

import gregor.avro.WebhookEvent;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

// Recording is best effort. A failure must not fail or repeat delivery processing.
@Slf4j
@Component
@RequiredArgsConstructor
public class EndpointProbeRecorder {

    private final MeterRegistry meterRegistry;

    public void recordConfirmedClaim(WebhookEvent webhookEvent) {
        BestEffortRecording.record(
                () -> log.info(
                        "Endpoint circuit breaker probe claimed [eventId={}] [tenantId={}] [endpointId={}] [replayCount={}] [attemptNumber={}]",
                        webhookEvent.getEventId(),
                        webhookEvent.getTenantId(),
                        webhookEvent.getEndpointId(),
                        webhookEvent.getReplayCount(),
                        webhookEvent.getDeliveryAttemptCount() + 1
                ),
                () -> this.meterRegistry.counter("gregor.endpoint.circuit.breaker.probes").increment(),
                () -> log.warn("Endpoint circuit breaker probe metric was not recorded")
        );
    }

    public void recordUnconfirmedClaim(WebhookEvent webhookEvent) {
        BestEffortRecording.writeLog(() -> log.warn(
                "Endpoint circuit breaker probe claim is not confirmed, deferring delivery [eventId={}] [tenantId={}] [endpointId={}] [replayCount={}] [attemptNumber={}]",
                webhookEvent.getEventId(),
                webhookEvent.getTenantId(),
                webhookEvent.getEndpointId(),
                webhookEvent.getReplayCount(),
                webhookEvent.getDeliveryAttemptCount() + 1
        ));
    }
}
