package gregor.service;

import gregor.component.EndpointCircuitBreakerTransitionRecorder;
import gregor.config.properties.CircuitBreakerProperties;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointHealthRepository;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

@Service
@RequiredArgsConstructor
public class EndpointCircuitBreakerService {

    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository;
    private final EndpointHealthRepository endpointHealthRepository;
    private final EndpointCircuitBreakerTransitionRecorder endpointCircuitBreakerTransitionRecorder;
    private final CircuitBreakerProperties circuitBreakerProperties;

    public void evaluate(EndpointHealthKey endpointHealthKey) {
        for (int updateAttempt = 0; updateAttempt < EndpointHealthService.MAXIMUM_UPDATE_ATTEMPTS && !Thread.currentThread().isInterrupted(); updateAttempt++) {
            // Reading health first could combine old health with a newer breaker revision.
            EndpointCircuitBreaker storedEndpointCircuitBreaker = this.endpointCircuitBreakerRepository.findByKey(endpointHealthKey).orElse(null);
            EndpointHealth endpointHealth = this.endpointHealthRepository.findByKey(endpointHealthKey).filter(EndpointHealthPolicy::isConsistent).orElseThrow(EndpointCircuitBreakerService::notConfirmed);
            Optional<EndpointCircuitBreaker> updatedEndpointCircuitBreaker = EndpointCircuitBreakerPolicy.evaluate(storedEndpointCircuitBreaker, endpointHealth, this.circuitBreakerProperties);
            if (updatedEndpointCircuitBreaker.isEmpty()) {
                return;
            }
            if (this.write(updatedEndpointCircuitBreaker.get(), storedEndpointCircuitBreaker)) {
                this.endpointCircuitBreakerTransitionRecorder.recordTransition(storedEndpointCircuitBreaker, updatedEndpointCircuitBreaker.get());
                return;
            }
        }
        throw notConfirmed();
    }

    public Optional<Instant> findOpenUntil(EndpointHealthKey endpointHealthKey, Instant readAt) {
        return this.endpointCircuitBreakerRepository
                .findCurrentByKey(endpointHealthKey)
                .filter(endpointCircuitBreaker -> Objects.equals(EndpointCircuitBreakerPolicy.effectiveState(endpointCircuitBreaker, readAt), CircuitBreakerState.OPEN))
                .map(EndpointCircuitBreaker::openUntil);
    }

    private boolean write(EndpointCircuitBreaker updatedEndpointCircuitBreaker, @Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker) {
        return Objects.isNull(storedEndpointCircuitBreaker)
                ? this.endpointCircuitBreakerRepository.insertIfAbsent(updatedEndpointCircuitBreaker)
                : this.endpointCircuitBreakerRepository.replace(updatedEndpointCircuitBreaker, storedEndpointCircuitBreaker.revision());
    }

    private static IllegalStateException notConfirmed() {
        return new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
    }
}
