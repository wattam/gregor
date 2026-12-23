package gregor.component;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.read.ListAppender;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthState;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

class EndpointHealthTransitionRecorderTests {

    private static final String COUNTER_NAME = "gregor.endpoint.health.transitions";
    private static final String FIRST_RECORD_MESSAGE =
            "Endpoint health transition [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [from=NONE] [to=HEALTHY] [transitionedAt=2026-01-01T12:00:00Z]";
    private static final EndpointHealth HEALTHY_ENDPOINT_HEALTH = EndpointHealthFixtures.health(
            EndpointHealthFixtures.ENDPOINT_HEALTH_KEY,
            1L,
            EndpointHealthState.HEALTHY,
            EndpointHealthFixtures.FIRST_ATTEMPTED_AT,
            0,
            1,
            EndpointHealthFixtures.signals("S")
    );

    @SuppressWarnings("LoggerInitializedWithForeignClass")
    private final Logger logger = (Logger) LoggerFactory.getLogger(EndpointHealthTransitionRecorder.class);
    private final ListAppender<ILoggingEvent> listAppender = new ListAppender<>();
    private final Appender<ILoggingEvent> failingAppender = Mockito.mock();
    private final SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
    private final EndpointHealthTransitionRecorder endpointHealthTransitionRecorder = new EndpointHealthTransitionRecorder(this.simpleMeterRegistry);

    @BeforeEach
    void captureLogs() {
        this.logger.setLevel(Level.INFO);
        this.listAppender.start();
        this.logger.addAppender(this.listAppender);
    }

    @AfterEach
    void releaseLogs() {
        this.logger.detachAppender(this.listAppender);
        this.logger.detachAppender(this.failingAppender);
        this.logger.setLevel(null);
    }

    @Test
    void recordsAFirstRecordAsATransitionFromNone() {
        this.endpointHealthTransitionRecorder.recordTransition(null, HEALTHY_ENDPOINT_HEALTH);

        this.assertSingleTransition("NONE", "HEALTHY");
        Assertions.assertThat(this.listAppender.list).singleElement().satisfies(loggingEvent -> assertLog(loggingEvent, Level.INFO, FIRST_RECORD_MESSAGE));
    }

    @Test
    void recordsAStateChangeWithTheNewTransitionTime() {
        EndpointHealth degradedEndpointHealth = failing(4, EndpointHealthState.DEGRADED);
        EndpointHealth unhealthyEndpointHealth = EndpointHealthFixtures.health(
                EndpointHealthFixtures.ENDPOINT_HEALTH_KEY,
                5L,
                EndpointHealthState.UNHEALTHY,
                EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plusSeconds(240),
                5,
                0,
                EndpointHealthFixtures.signals("FFFFF")
        );

        this.endpointHealthTransitionRecorder.recordTransition(degradedEndpointHealth, unhealthyEndpointHealth);

        this.assertSingleTransition("DEGRADED", "UNHEALTHY");
        Assertions.assertThat(this.listAppender.list).singleElement().satisfies(loggingEvent -> assertLog(
                loggingEvent,
                Level.INFO,
                "Endpoint health transition [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [from=DEGRADED] [to=UNHEALTHY] [transitionedAt=2026-01-01T12:04:00Z]"
        ));
    }

    @Test
    void recordsNothingForAnUnchangedState() {
        this.endpointHealthTransitionRecorder.recordTransition(failing(1, EndpointHealthState.DEGRADED), failing(2, EndpointHealthState.DEGRADED));

        Assertions.assertThat(this.simpleMeterRegistry.getMeters()).isEmpty();
        Assertions.assertThat(this.listAppender.list).isEmpty();
    }

    @Test
    void writesOneFixedWarningWhenTheCounterFails() {
        MeterRegistry failingMeterRegistry = Mockito.mock(
                MeterRegistry.class,
                _ -> {
                    throw new IllegalStateException("private metric detail");
                }
        );

        new EndpointHealthTransitionRecorder(failingMeterRegistry).recordTransition(null, HEALTHY_ENDPOINT_HEALTH);

        Assertions.assertThat(this.listAppender.list).satisfiesExactly(
                loggingEvent -> assertLog(loggingEvent, Level.INFO, FIRST_RECORD_MESSAGE),
                loggingEvent -> assertLog(loggingEvent, Level.WARN, "Endpoint health transition metric was not recorded")
        );
    }

    @Test
    void countsTheTransitionWhenTheLogFails() {
        this.failLogging();

        this.endpointHealthTransitionRecorder.recordTransition(null, HEALTHY_ENDPOINT_HEALTH);

        this.assertSingleTransition("NONE", "HEALTHY");
    }

    @Test
    void returnsNormallyWhenTheCounterAndTheLogFail() {
        this.failLogging();
        MeterRegistry failingMeterRegistry = Mockito.mock(
                MeterRegistry.class,
                _ -> {
                    throw new IllegalStateException("private metric detail");
                }
        );

        Assertions.assertThatCode(() -> new EndpointHealthTransitionRecorder(failingMeterRegistry).recordTransition(null, HEALTHY_ENDPOINT_HEALTH)).doesNotThrowAnyException();
    }

    private void failLogging() {
        Mockito.doThrow(new IllegalStateException("private log detail")).when(this.failingAppender).doAppend(Mockito.any());
        this.logger.addAppender(this.failingAppender);
    }

    private void assertSingleTransition(String from, String to) {
        Assertions.assertThat(this.simpleMeterRegistry.getMeters()).singleElement().extracting(Meter::getId).satisfies(id -> {
            Assertions.assertThat(id.getName()).isEqualTo(COUNTER_NAME);
            Assertions.assertThat(id.getTags()).containsExactlyInAnyOrder(Tag.of("from", from), Tag.of("to", to));
        });
        Counter counter = this.simpleMeterRegistry.get(COUNTER_NAME).counter();
        Assertions.assertThat(counter.count()).isEqualTo(1.0D);
    }

    private static void assertLog(ILoggingEvent loggingEvent, Level level, String message) {
        Assertions.assertThat(loggingEvent.getLevel()).isEqualTo(level);
        Assertions.assertThat(loggingEvent.getFormattedMessage()).isEqualTo(message);
        Assertions.assertThat(loggingEvent.getThrowableProxy()).isNull();
    }

    private static EndpointHealth failing(int failureCount, EndpointHealthState endpointHealthState) {
        return EndpointHealthFixtures.health(
                EndpointHealthFixtures.ENDPOINT_HEALTH_KEY,
                failureCount,
                endpointHealthState,
                EndpointHealthFixtures.FIRST_ATTEMPTED_AT,
                failureCount,
                0,
                EndpointHealthFixtures.signals("F".repeat(failureCount))
        );
    }
}
