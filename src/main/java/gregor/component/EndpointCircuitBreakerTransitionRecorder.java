package gregor.component;

import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;

import java.util.Objects;

// Recording is best effort. A failure must not repeat a confirmed update.
@Slf4j
@Component
@RequiredArgsConstructor
public class EndpointCircuitBreakerTransitionRecorder {

    private final MeterRegistry meterRegistry;

    public void recordTransition(@Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker, EndpointCircuitBreaker updatedEndpointCircuitBreaker) {
        String from = effectiveStateBeforeUpdate(storedEndpointCircuitBreaker).name();
        String to = updatedEndpointCircuitBreaker.state().name();
        BestEffortRecording.record(
                () -> log.info(
                        "Endpoint circuit breaker transition [tenantId={}] [endpointId={}] [from={}] [to={}]",
                        updatedEndpointCircuitBreaker.endpointHealthKey().tenantId(),
                        updatedEndpointCircuitBreaker.endpointHealthKey().endpointId(),
                        from,
                        to
                ),
                () -> this.meterRegistry.counter("gregor.endpoint.circuit.breaker.transitions", "from", from, "to", to).increment(),
                () -> log.warn("Endpoint circuit breaker transition metric was not recorded")
        );
    }

    // Only a signal at or after openUntil can change an open breaker.
    private static CircuitBreakerState effectiveStateBeforeUpdate(@Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker) {
        return Objects.nonNull(storedEndpointCircuitBreaker) && Objects.equals(storedEndpointCircuitBreaker.state(), CircuitBreakerState.OPEN) ? CircuitBreakerState.HALF_OPEN : CircuitBreakerState.CLOSED;
    }
}
