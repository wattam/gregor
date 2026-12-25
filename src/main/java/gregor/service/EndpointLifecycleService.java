package gregor.service;

import gregor.component.EndpointLifecycleTransitionRecorder;
import gregor.config.properties.LifecycleProperties;
import gregor.dto.EndpointHealthFailureResponse;
import gregor.dto.EndpointLifecycleAction;
import gregor.dto.EndpointLifecycleCommandRequest;
import gregor.dto.EndpointLifecycleInspectionResponse;
import gregor.dto.EndpointLifecycleResponse;
import gregor.dto.RecentFailuresStatus;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.exception.EndpointHealthQueryException;
import gregor.exception.EndpointLifecycleException;
import gregor.exception.EndpointLifecycleException.Reason;
import gregor.repository.EndpointLifecycleRepository;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Supplier;

@Service
@RequiredArgsConstructor
public class EndpointLifecycleService {

    private final EndpointLifecycleRepository endpointLifecycleRepository;
    private final EndpointHealthQueryService endpointHealthQueryService;
    private final EndpointLifecycleTransitionRecorder endpointLifecycleTransitionRecorder;
    private final LifecycleProperties lifecycleProperties;
    private final Clock clock;

    public EndpointLifecycleInspectionResponse inspect(EndpointHealthKey endpointHealthKey) {
        EndpointLifecycleResponse endpointLifecycleResponse = EndpointLifecycleResponse.from(endpointHealthKey, this.findLatest(endpointHealthKey));
        try {
            List<EndpointHealthFailureResponse> recentFailures = this.endpointHealthQueryService.find(endpointHealthKey).recentFailures();
            return EndpointLifecycleInspectionResponse.from(endpointLifecycleResponse, RecentFailuresStatus.AVAILABLE, recentFailures);
        } catch (EndpointHealthQueryException exception) {
            RecentFailuresStatus recentFailuresStatus = Objects.equals(exception.getReason(), EndpointHealthQueryException.Reason.NOT_FOUND) ? RecentFailuresStatus.NO_RECORD : RecentFailuresStatus.UNAVAILABLE;
            return EndpointLifecycleInspectionResponse.from(endpointLifecycleResponse, recentFailuresStatus, List.of());
        }
    }

    public EndpointLifecycleResponse apply(EndpointHealthKey endpointHealthKey, EndpointLifecycleAction endpointLifecycleAction, EndpointLifecycleCommandRequest endpointLifecycleCommandRequest) {
        if (!this.lifecycleProperties.writesEnabled()) {
            throw new EndpointLifecycleException(Reason.WRITES_DISABLED);
        }
        // Every cycle writes the same transition, so its ID identifies an earlier write with an unknown result.
        UUID transitionId = UUID.randomUUID();
        Instant transitionedAt = this.clock.instant().truncatedTo(ChronoUnit.MILLIS);
        boolean writeAttempted = false;
        for (int commandCycle = 0; commandCycle < EndpointHealthService.MAXIMUM_UPDATE_ATTEMPTS && !Thread.currentThread().isInterrupted(); commandCycle++) {
            EndpointLifecycleTransition latestEndpointLifecycleTransition = this.findLatest(endpointHealthKey);
            EndpointLifecycleResponse currentEndpointLifecycleResponse = EndpointLifecycleResponse.from(endpointHealthKey, latestEndpointLifecycleTransition);
            if (currentEndpointLifecycleResponse.revision() != endpointLifecycleCommandRequest.expectedRevision()) {
                if (!writeAttempted) {
                    throw new EndpointLifecycleException(Reason.REVISION_CONFLICT);
                }
                return this.resolveAttemptedTransition(endpointHealthKey, latestEndpointLifecycleTransition, endpointLifecycleCommandRequest.expectedRevision() + 1L, transitionId);
            }
            EndpointLifecycleState targetEndpointLifecycleState = EndpointLifecyclePolicy.apply(endpointLifecycleAction, currentEndpointLifecycleResponse.state());
            if (Objects.equals(targetEndpointLifecycleState, currentEndpointLifecycleResponse.state())) {
                return currentEndpointLifecycleResponse;
            }
            EndpointLifecycleTransition newEndpointLifecycleTransition = createTransition(currentEndpointLifecycleResponse, targetEndpointLifecycleState, endpointLifecycleCommandRequest, transitionId, transitionedAt);
            writeAttempted = true;
            if (this.endpointLifecycleRepository.insertIfAbsent(newEndpointLifecycleTransition)) {
                return this.confirm(newEndpointLifecycleTransition);
            }
        }
        throw new EndpointLifecycleException(Reason.UNAVAILABLE);
    }

    private @Nullable EndpointLifecycleTransition findLatest(EndpointHealthKey endpointHealthKey) {
        return read(() -> this.endpointLifecycleRepository.findLatest(endpointHealthKey)).orElse(null);
    }

    private EndpointLifecycleResponse resolveAttemptedTransition(EndpointHealthKey endpointHealthKey, @Nullable EndpointLifecycleTransition latestEndpointLifecycleTransition, long attemptedRevision, UUID transitionId) {
        EndpointLifecycleTransition storedEndpointLifecycleTransition = latestEndpointLifecycleTransition;
        if (Objects.isNull(latestEndpointLifecycleTransition) || latestEndpointLifecycleTransition.revision() != attemptedRevision) {
            storedEndpointLifecycleTransition = read(() -> this.endpointLifecycleRepository.findByRevision(endpointHealthKey, attemptedRevision)).orElseThrow(() -> new EndpointLifecycleException(Reason.UNAVAILABLE));
        }
        if (!Objects.equals(storedEndpointLifecycleTransition.transitionId(), transitionId)) {
            throw new EndpointLifecycleException(Reason.REVISION_CONFLICT);
        }
        return this.confirm(storedEndpointLifecycleTransition);
    }

    private EndpointLifecycleResponse confirm(EndpointLifecycleTransition endpointLifecycleTransition) {
        this.endpointLifecycleTransitionRecorder.recordTransition(endpointLifecycleTransition);
        return EndpointLifecycleResponse.from(endpointLifecycleTransition.endpointHealthKey(), endpointLifecycleTransition);
    }

    private static EndpointLifecycleTransition createTransition(EndpointLifecycleResponse currentEndpointLifecycleResponse, EndpointLifecycleState targetEndpointLifecycleState, EndpointLifecycleCommandRequest endpointLifecycleCommandRequest, UUID transitionId, Instant transitionedAt) {
        if (currentEndpointLifecycleResponse.revision() == Long.MAX_VALUE) {
            throw new EndpointLifecycleException(Reason.UNAVAILABLE);
        }
        EndpointHealthKey endpointHealthKey = new EndpointHealthKey(currentEndpointLifecycleResponse.tenantId(), currentEndpointLifecycleResponse.endpointId());
        return new EndpointLifecycleTransition(endpointHealthKey, currentEndpointLifecycleResponse.revision() + 1L, transitionId, currentEndpointLifecycleResponse.state(), targetEndpointLifecycleState, endpointLifecycleCommandRequest.actor(), EndpointLifecycleActorType.OPERATOR, endpointLifecycleCommandRequest.reason(), transitionedAt);
    }

    private static <T> T read(Supplier<T> storageRead) {
        try {
            return storageRead.get();
        } catch (RuntimeException exception) {
            throw new EndpointLifecycleException(Reason.UNAVAILABLE);
        }
    }
}
