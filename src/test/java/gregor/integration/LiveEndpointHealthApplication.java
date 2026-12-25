package gregor.integration;

import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.DeliveryOutcome;
import gregor.controller.EndpointHealthController;
import gregor.controller.advice.EndpointHealthControllerAdvice;
import gregor.entity.EndpointHealthKey;
import gregor.service.DeliveryAttemptPersistenceService;
import org.assertj.core.api.Assertions;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import java.util.function.UnaryOperator;

final class LiveEndpointHealthApplication implements AutoCloseable {

    static final Instant FIRST_ATTEMPTED_AT = Instant.parse("2026-01-01T12:00:00Z");

    private final ConfigurableApplicationContext applicationContext;
    private final MockMvc mockMvc;

    LiveEndpointHealthApplication(UnaryOperator<Object> decorateBean, String... overrides) {
        this(Clock.systemUTC(), decorateBean, overrides);
    }

    LiveEndpointHealthApplication(Clock clock, UnaryOperator<Object> decorateBean, String... overrides) {
        this.applicationContext = LiveTestApplication.start("30d", clock, decorateBean, overrides);
        this.mockMvc = MockMvcBuilders
                .standaloneSetup(this.get(EndpointHealthController.class))
                .setControllerAdvice(this.get(EndpointHealthControllerAdvice.class))
                .setMessageConverters(new JacksonJsonHttpMessageConverter(this.get(JsonMapper.class)))
                .build();
    }

    <T> T get(Class<T> beanType) {
        return this.applicationContext.getBean(beanType);
    }

    CassandraTestRows rows() {
        return LiveTestApplication.rows(this.applicationContext);
    }

    // Maps F to a retryable failure and S to a success. Attempts are one second apart, oldest first.
    void project(EndpointHealthKey endpointHealthKey, String outcomes, Instant firstAttemptedAt) {
        for (int index = 0; index < outcomes.length(); index++) {
            this.project(endpointHealthKey, UUID.randomUUID(), outcomes.charAt(index) == 'S', firstAttemptedAt.plusSeconds(index));
        }
    }

    void project(EndpointHealthKey endpointHealthKey, UUID eventId, boolean succeeded, Instant attemptedAt) {
        DeliveryFailureDetails deliveryFailureDetails = succeeded ? null : new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null);
        DeliveryAttempt deliveryAttempt = DeliveryAttempt
                .newBuilder(DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId.toString(), 1, deliveryFailureDetails))
                .setTenantId(endpointHealthKey.tenantId().toString())
                .setEndpointId(endpointHealthKey.endpointId().toString())
                .setReplayCount(0)
                .setAttemptedAt(attemptedAt)
                .setOutcome(succeeded ? DeliveryOutcome.SUCCEEDED : DeliveryOutcome.RETRYABLE_FAILURE)
                .setHttpStatus(succeeded ? 204 : 503)
                .build();
        this.get(DeliveryAttemptPersistenceService.class).persist(deliveryAttempt);
    }

    MockHttpServletResponse getRecord(EndpointHealthKey endpointHealthKey) throws Exception {
        return this.perform("/" + endpointHealthKey.tenantId() + "/" + endpointHealthKey.endpointId());
    }

    JsonNode list(String query) throws Exception {
        MockHttpServletResponse response = this.perform("?" + query);
        Assertions.assertThat(response.getStatus()).as(query).isEqualTo(200);
        return this.read(response);
    }

    JsonNode read(MockHttpServletResponse response) throws Exception {
        return this.get(JsonMapper.class).readTree(response.getContentAsString());
    }

    private MockHttpServletResponse perform(String pathSuffix) throws Exception {
        return this.mockMvc.perform(MockMvcRequestBuilders.get(URI.create("/api/endpoint-health" + pathSuffix))).andReturn().getResponse();
    }

    @Override
    public void close() {
        this.applicationContext.close();
    }
}
