package gregor.controller;

import gregor.config.OfflineKafkaTest;
import gregor.repository.EndpointHealthRepository;
import gregor.repository.EndpointLifecycleRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.ObjectMapper;

@OfflineKafkaTest
@SpringBootTest(properties = "gregor.webhook.lifecycle.writes-enabled=false")
class EndpointLifecycleWriteRestrictionTests {

    private static final String VALID_BODY = EndpointLifecycleHttpFixtures.body(0L, "alice", "Receiver maintenance");

    @Autowired
    private WebApplicationContext webApplicationContext;
    @Autowired
    private ObjectMapper objectMapper;
    @MockitoBean
    private EndpointLifecycleRepository endpointLifecycleRepository;
    @MockitoBean
    private EndpointHealthRepository endpointHealthRepository;

    private MockMvc mockMvc;

    @BeforeEach
    void configureMvc() {
        this.mockMvc = MockMvcBuilders.webAppContextSetup(this.webApplicationContext).build();
    }

    @ParameterizedTest
    @ValueSource(strings = {"/disable", "/re-enable"})
    void validatesCommandsAndThenRejectsThemWithoutStorageAccess(String command) throws Exception {
        String path = EndpointLifecycleHttpFixtures.RECORD_PATH + command;

        this.assertProblem(EndpointLifecycleHttpFixtures.command(path, "application/json", VALID_BODY), 403, "Lifecycle writes disabled", "Endpoint lifecycle writes are disabled.");
        this.assertProblem(EndpointLifecycleHttpFixtures.command(path, "application/json", "{"), 400, "Invalid request", EndpointLifecycleHttpFixtures.INVALID_REQUEST_DETAIL);
        this.assertProblem(EndpointLifecycleHttpFixtures.command(path, "text/plain", VALID_BODY), 415, "Unsupported media type", EndpointLifecycleHttpFixtures.UNSUPPORTED_MEDIA_TYPE_DETAIL);

        Mockito.verifyNoInteractions(this.endpointLifecycleRepository, this.endpointHealthRepository);
    }

    @Test
    void keepsInspectionAvailable() throws Exception {
        Assertions.assertThat(this.perform(MockMvcRequestBuilders.get(EndpointLifecycleHttpFixtures.RECORD_PATH)).getStatus()).isEqualTo(200);
    }

    private void assertProblem(MockHttpServletRequestBuilder mockHttpServletRequestBuilder, int status, String title, String detail) throws Exception {
        EndpointLifecycleHttpFixtures.assertProblem(this.objectMapper, this.perform(mockHttpServletRequestBuilder), status, title, detail);
    }

    private MockHttpServletResponse perform(MockHttpServletRequestBuilder mockHttpServletRequestBuilder) throws Exception {
        return this.mockMvc.perform(mockHttpServletRequestBuilder).andReturn().getResponse();
    }
}
