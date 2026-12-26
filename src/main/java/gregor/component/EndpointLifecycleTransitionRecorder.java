package gregor.component;

import gregor.entity.EndpointLifecycleTransition;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

// Recording is best effort. The actor and the reason can be operator text and are never logged.
@Slf4j
@Component
@RequiredArgsConstructor
public class EndpointLifecycleTransitionRecorder {

    private final MeterRegistry meterRegistry;

    public void recordTransition(EndpointLifecycleTransition endpointLifecycleTransition) {
        String from = endpointLifecycleTransition.fromState().name();
        String to = endpointLifecycleTransition.toState().name();
        BestEffortRecording.record(() -> log.info("Endpoint lifecycle transition [tenantId={}] [endpointId={}] [from={}] [to={}] [revision={}] [transitionedAt={}]", endpointLifecycleTransition.endpointHealthKey().tenantId(), endpointLifecycleTransition.endpointHealthKey().endpointId(), from, to, endpointLifecycleTransition.revision(), endpointLifecycleTransition.transitionedAt()), () -> this.meterRegistry.counter("gregor.endpoint.lifecycle.transitions", "from", from, "to", to).increment(), () -> log.warn("Endpoint lifecycle transition metric was not recorded"));
    }
}
