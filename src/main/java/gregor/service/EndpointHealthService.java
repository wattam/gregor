package gregor.service;

import gregor.component.EndpointHealthTransitionRecorder;
import gregor.entity.DeliveryAttempt;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.repository.EndpointHealthRepository;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.Optional;

@Service
@RequiredArgsConstructor
public class EndpointHealthService {

    public static final int MAXIMUM_UPDATE_ATTEMPTS = 10;

    private final EndpointHealthRepository endpointHealthRepository;
    private final EndpointHealthTransitionRecorder endpointHealthTransitionRecorder;

    public void project(DeliveryAttempt storedDeliveryAttempt) {
        EndpointHealthKey endpointHealthKey = new EndpointHealthKey(storedDeliveryAttempt.tenantId(), storedDeliveryAttempt.endpointId());
        EndpointHealthSignal endpointHealthSignal = EndpointHealthSignal.from(storedDeliveryAttempt);
        for (int updateAttempt = 0; updateAttempt < MAXIMUM_UPDATE_ATTEMPTS && !Thread.currentThread().isInterrupted(); updateAttempt++) {
            EndpointHealth storedEndpointHealth = this.endpointHealthRepository.findByKey(endpointHealthKey).orElse(null);
            if (Objects.nonNull(storedEndpointHealth) && !EndpointHealthPolicy.isConsistent(storedEndpointHealth)) {
                throw notConfirmed();
            }
            Optional<EndpointHealth> updatedEndpointHealth = EndpointHealthPolicy.apply(storedEndpointHealth, endpointHealthKey, endpointHealthSignal);
            if (updatedEndpointHealth.isEmpty()) {
                return;
            }
            if (this.write(updatedEndpointHealth.get(), storedEndpointHealth)) {
                this.endpointHealthTransitionRecorder.recordTransition(storedEndpointHealth, updatedEndpointHealth.get());
                return;
            }
        }
        throw notConfirmed();
    }

    private boolean write(EndpointHealth updatedEndpointHealth, @Nullable EndpointHealth storedEndpointHealth) {
        return Objects.isNull(storedEndpointHealth) ? this.endpointHealthRepository.insertIfAbsent(updatedEndpointHealth) : this.endpointHealthRepository.replace(updatedEndpointHealth, storedEndpointHealth.revision());
    }

    private static IllegalStateException notConfirmed() {
        return new IllegalStateException("Endpoint health persistence not confirmed");
    }
}
