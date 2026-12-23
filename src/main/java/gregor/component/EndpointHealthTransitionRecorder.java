package gregor.component;

import gregor.entity.EndpointHealth;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;

import java.util.Objects;

// Recording is best effort. A failure must not repeat a confirmed projection.
@Slf4j
@Component
@RequiredArgsConstructor
public class EndpointHealthTransitionRecorder {

    private final MeterRegistry meterRegistry;

    public void recordTransition(@Nullable EndpointHealth storedEndpointHealth, EndpointHealth updatedEndpointHealth) {
        if (Objects.nonNull(storedEndpointHealth) && Objects.equals(storedEndpointHealth.state(), updatedEndpointHealth.state())) {
            return;
        }
        String from = Objects.isNull(storedEndpointHealth) ? "NONE" : storedEndpointHealth.state().name();
        String to = updatedEndpointHealth.state().name();
        writeLog(() -> log.info(
                "Endpoint health transition [tenantId={}] [endpointId={}] [from={}] [to={}] [transitionedAt={}]",
                updatedEndpointHealth.endpointHealthKey().tenantId(),
                updatedEndpointHealth.endpointHealthKey().endpointId(),
                from,
                to,
                updatedEndpointHealth.transitionedAt()
        ));
        try {
            this.meterRegistry.counter("gregor.endpoint.health.transitions", "from", from, "to", to).increment();
        } catch (RuntimeException exception) {
            writeLog(() -> log.warn("Endpoint health transition metric was not recorded"));
        }
    }

    private static void writeLog(Runnable logCall) {
        try {
            logCall.run();
        } catch (RuntimeException exception) {
            // A log failure has no other output.
        }
    }
}
