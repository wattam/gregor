package gregor.integration;

import gregor.controller.ReplayController;
import gregor.controller.advice.ReplayControllerAdvice;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Clock;
import java.util.UUID;
import java.util.function.UnaryOperator;

final class LiveReplayApplication implements AutoCloseable {

    private final ConfigurableApplicationContext applicationContext;
    private final MockMvc mockMvc;

    LiveReplayApplication(String retention, Clock clock, UnaryOperator<Object> decorateBean, String... overrides) {
        this.applicationContext = LiveTestApplication.start(retention, clock, decorateBean, overrides);
        this.mockMvc = MockMvcBuilders.standaloneSetup(this.get(ReplayController.class)).setControllerAdvice(this.get(ReplayControllerAdvice.class)).build();
    }

    <T> T get(Class<T> beanType) {
        return this.applicationContext.getBean(beanType);
    }

    CassandraTestRows rows() {
        return LiveTestApplication.rows(this.applicationContext);
    }

    MockHttpServletResponse post(UUID occurrenceId) throws Exception {
        return this.mockMvc.perform(MockMvcRequestBuilders.post("/api/dead-letter-occurrences/{occurrenceId}/replay", occurrenceId)).andReturn().getResponse();
    }

    @Override
    public void close() {
        this.applicationContext.close();
    }
}
