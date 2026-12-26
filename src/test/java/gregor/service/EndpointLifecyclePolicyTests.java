package gregor.service;

import gregor.dto.EndpointLifecycleAction;
import gregor.entity.EndpointLifecycleState;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class EndpointLifecyclePolicyTests {

    @ParameterizedTest
    @CsvSource({"DISABLE, ENABLED, MANUALLY_DISABLED", "DISABLE, AUTOMATICALLY_DISABLED, MANUALLY_DISABLED", "DISABLE, RECOVERING, MANUALLY_DISABLED", "DISABLE, MANUALLY_DISABLED, MANUALLY_DISABLED", "RE_ENABLE, MANUALLY_DISABLED, ENABLED", "RE_ENABLE, RECOVERING, ENABLED", "RE_ENABLE, AUTOMATICALLY_DISABLED, RECOVERING", "RE_ENABLE, ENABLED, ENABLED"})
    void appliesEachActionToEachState(EndpointLifecycleAction endpointLifecycleAction, EndpointLifecycleState currentEndpointLifecycleState, EndpointLifecycleState expectedEndpointLifecycleState) {
        Assertions.assertThat(EndpointLifecyclePolicy.apply(endpointLifecycleAction, currentEndpointLifecycleState)).isEqualTo(expectedEndpointLifecycleState);
    }

    @ParameterizedTest
    @CsvSource({"ENABLED, true", "RECOVERING, true", "MANUALLY_DISABLED, false", "AUTOMATICALLY_DISABLED, false"})
    void permitsDeliveryOnlyForEnabledAndRecoveringEndpoints(EndpointLifecycleState endpointLifecycleState, boolean expectedPermitted) {
        Assertions.assertThat(EndpointLifecyclePolicy.permitsDelivery(endpointLifecycleState)).isEqualTo(expectedPermitted);
    }
}
