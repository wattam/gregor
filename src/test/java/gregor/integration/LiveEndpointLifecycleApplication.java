package gregor.integration;

import gregor.controller.EndpointLifecycleController;
import gregor.controller.advice.EndpointLifecycleControllerAdvice;
import gregor.entity.EndpointHealthKey;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Clock;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

// Adds the lifecycle API, with writes enabled, to the live endpoint health application.
final class LiveEndpointLifecycleApplication implements AutoCloseable {

    private final LiveEndpointHealthApplication liveEndpointHealthApplication;
    private final MockMvc mockMvc;

    LiveEndpointLifecycleApplication(Clock clock, UnaryOperator<Object> unaryOperator, String... overrides) {
        this.liveEndpointHealthApplication = new LiveEndpointHealthApplication(clock, unaryOperator, Stream.concat(Stream.of("--gregor.webhook.lifecycle.writes-enabled=true"), Stream.of(overrides)).toArray(String[]::new));
        this.mockMvc = MockMvcBuilders.standaloneSetup(this.get(EndpointLifecycleController.class)).setControllerAdvice(this.get(EndpointLifecycleControllerAdvice.class)).setMessageConverters(new JacksonJsonHttpMessageConverter(this.get(JsonMapper.class))).build();
    }

    <T> T get(Class<T> beanClass) {
        return this.liveEndpointHealthApplication.get(beanClass);
    }

    CassandraTestRows rows() {
        return this.liveEndpointHealthApplication.rows();
    }

    LiveEndpointHealthApplication health() {
        return this.liveEndpointHealthApplication;
    }

    MockHttpServletResponse inspect(EndpointHealthKey endpointHealthKey) {
        return this.perform(MockMvcRequestBuilders.get("/api/endpoint-lifecycle/{tenantId}/{endpointId}", endpointHealthKey.tenantId(), endpointHealthKey.endpointId()));
    }

    MockHttpServletResponse disable(EndpointHealthKey endpointHealthKey, long expectedRevision, String actor) {
        return this.command(endpointHealthKey, "disable", expectedRevision, actor);
    }

    MockHttpServletResponse reEnable(EndpointHealthKey endpointHealthKey, long expectedRevision, String actor) {
        return this.command(endpointHealthKey, "re-enable", expectedRevision, actor);
    }

    JsonNode read(MockHttpServletResponse mockHttpServletResponse) {
        return this.get(JsonMapper.class).readTree(mockHttpServletResponse.getContentAsByteArray());
    }

    private MockHttpServletResponse command(EndpointHealthKey endpointHealthKey, String command, long expectedRevision, String actor) {
        String body = "{\"expectedRevision\":%d,\"actor\":\"%s\",\"reason\":\"Receiver maintenance\"}".formatted(expectedRevision, actor);
        return this.perform(MockMvcRequestBuilders.post("/api/endpoint-lifecycle/{tenantId}/{endpointId}/{command}", endpointHealthKey.tenantId(), endpointHealthKey.endpointId(), command).contentType(MediaType.APPLICATION_JSON).content(body));
    }

    // Commands run inside Runnable fixtures, which cannot throw checked exceptions.
    private MockHttpServletResponse perform(MockHttpServletRequestBuilder mockHttpServletRequestBuilder) {
        try {
            return this.mockMvc.perform(mockHttpServletRequestBuilder).andReturn().getResponse();
        } catch (Exception exception) {
            throw new IllegalStateException("Lifecycle request failed", exception);
        }
    }

    @Override
    public void close() {
        this.liveEndpointHealthApplication.close();
    }
}
