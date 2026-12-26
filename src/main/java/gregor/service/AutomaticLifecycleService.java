package gregor.service;

import gregor.component.EndpointLifecycleTransitionRecorder;
import gregor.dto.AutomaticLifecycleDecision;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.repository.EndpointHealthRepository;
import gregor.repository.EndpointLifecycleRepository;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class AutomaticLifecycleService {

    private static final String ACTOR = "gregor";

    private final EndpointLifecycleRepository endpointLifecycleRepository;
    private final EndpointHealthRepository endpointHealthRepository;
    private final EndpointLifecycleTransitionRecorder endpointLifecycleTransitionRecorder;
    private final AutomaticLifecyclePolicy automaticLifecyclePolicy;
    private final Clock clock;

    public void evaluate(EndpointHealthKey endpointHealthKey) {
        if (!this.automaticLifecyclePolicy.isEnabled()) {
            return;
        }
        // Every cycle uses the same ID, so it also identifies an earlier write that is applied late.
        UUID transitionId = UUID.randomUUID();
        EndpointLifecycleTransition attemptedEndpointLifecycleTransition = null;
        for (int evaluationCycle = 0; evaluationCycle < EndpointHealthService.MAXIMUM_UPDATE_ATTEMPTS && !Thread.currentThread().isInterrupted(); evaluationCycle++) {
            // Reading health first could combine old health with a newer lifecycle revision.
            EndpointLifecycleTransition latestEndpointLifecycleTransition = this.endpointLifecycleRepository.findLatest(endpointHealthKey).orElse(null);
            Optional<EndpointLifecycleTransition> appliedEndpointLifecycleTransition = this.findApplied(attemptedEndpointLifecycleTransition, latestEndpointLifecycleTransition);
            if (appliedEndpointLifecycleTransition.isPresent()) {
                this.endpointLifecycleTransitionRecorder.recordTransition(appliedEndpointLifecycleTransition.get());
                return;
            }
            EndpointHealth endpointHealth = this.endpointHealthRepository.findByKey(endpointHealthKey).filter(EndpointHealthPolicy::isConsistent).orElseThrow(AutomaticLifecycleService::notConfirmed);
            Instant readAt = this.clock.instant();
            Optional<AutomaticLifecycleDecision> automaticLifecycleDecision = this.automaticLifecyclePolicy.evaluate(latestEndpointLifecycleTransition, endpointHealth, readAt);
            if (automaticLifecycleDecision.isEmpty()) {
                return;
            }
            attemptedEndpointLifecycleTransition = createTransition(endpointHealthKey, latestEndpointLifecycleTransition, automaticLifecycleDecision.get(), transitionId, readAt);
            if (this.endpointLifecycleRepository.insertIfAbsent(attemptedEndpointLifecycleTransition)) {
                this.endpointLifecycleTransitionRecorder.recordTransition(attemptedEndpointLifecycleTransition);
                return;
            }
        }
        throw notConfirmed();
    }

    // An empty result means that the attempted transition is not stored.
    private Optional<EndpointLifecycleTransition> findApplied(@Nullable EndpointLifecycleTransition attemptedEndpointLifecycleTransition, @Nullable EndpointLifecycleTransition latestEndpointLifecycleTransition) {
        if (Objects.isNull(attemptedEndpointLifecycleTransition) || Objects.isNull(latestEndpointLifecycleTransition) || latestEndpointLifecycleTransition.revision() < attemptedEndpointLifecycleTransition.revision()) {
            return Optional.empty();
        }
        EndpointLifecycleTransition storedEndpointLifecycleTransition = latestEndpointLifecycleTransition;
        if (latestEndpointLifecycleTransition.revision() > attemptedEndpointLifecycleTransition.revision()) {
            storedEndpointLifecycleTransition = this.endpointLifecycleRepository.findByRevision(attemptedEndpointLifecycleTransition.endpointHealthKey(), attemptedEndpointLifecycleTransition.revision()).orElseThrow(AutomaticLifecycleService::notConfirmed);
        }
        return Objects.equals(storedEndpointLifecycleTransition.transitionId(), attemptedEndpointLifecycleTransition.transitionId()) ? Optional.of(storedEndpointLifecycleTransition) : Optional.empty();
    }

    private static EndpointLifecycleTransition createTransition(EndpointHealthKey endpointHealthKey, @Nullable EndpointLifecycleTransition latestEndpointLifecycleTransition, AutomaticLifecycleDecision automaticLifecycleDecision, UUID transitionId, Instant readAt) {
        long currentRevision = Objects.isNull(latestEndpointLifecycleTransition) ? 0L : latestEndpointLifecycleTransition.revision();
        if (currentRevision == Long.MAX_VALUE) {
            throw notConfirmed();
        }
        EndpointLifecycleState currentEndpointLifecycleState = Objects.isNull(latestEndpointLifecycleTransition) ? EndpointLifecycleState.ENABLED : latestEndpointLifecycleTransition.toState();
        return new EndpointLifecycleTransition(endpointHealthKey, currentRevision + 1L, transitionId, currentEndpointLifecycleState, automaticLifecycleDecision.targetEndpointLifecycleState(), ACTOR, EndpointLifecycleActorType.SYSTEM, automaticLifecycleDecision.reason(), readAt.truncatedTo(ChronoUnit.MILLIS));
    }

    private static IllegalStateException notConfirmed() {
        return new IllegalStateException("Endpoint lifecycle evaluation not confirmed");
    }
}
