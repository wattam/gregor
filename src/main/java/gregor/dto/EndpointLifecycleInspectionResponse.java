package gregor.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import gregor.entity.EndpointLifecycleState;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.UUID;

public record EndpointLifecycleInspectionResponse(UUID tenantId, UUID endpointId, EndpointLifecycleState state, long revision, @Nullable EndpointLifecycleTransitionResponse latestTransition, RecentFailuresStatus recentFailuresStatus, @JsonInclude(JsonInclude.Include.ALWAYS) List<EndpointHealthFailureResponse> recentFailures) {

    public static EndpointLifecycleInspectionResponse from(EndpointLifecycleResponse endpointLifecycleResponse, RecentFailuresStatus recentFailuresStatus, List<EndpointHealthFailureResponse> recentFailures) {
        return new EndpointLifecycleInspectionResponse(endpointLifecycleResponse.tenantId(), endpointLifecycleResponse.endpointId(), endpointLifecycleResponse.state(), endpointLifecycleResponse.revision(), endpointLifecycleResponse.latestTransition(), recentFailuresStatus, recentFailures);
    }
}
