package gregor.component;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.read.ListAppender;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

class EndpointLifecycleTransitionRecorderTests {

    private static final String COUNTER_NAME = "gregor.endpoint.lifecycle.transitions";
    // The exact message shows that the actor and the reason are not logged.
    private static final String TRANSITION_MESSAGE = "Endpoint lifecycle transition [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] [from=AUTOMATICALLY_DISABLED] [to=RECOVERING] [revision=2] [transitionedAt=2026-01-01T12:00:00Z]";
    private static final EndpointLifecycleTransition ENDPOINT_LIFECYCLE_TRANSITION = EndpointLifecycleTransitionFixtures.transition(2L, EndpointLifecycleState.AUTOMATICALLY_DISABLED, EndpointLifecycleState.RECOVERING);

    @SuppressWarnings("LoggerInitializedWithForeignClass")
    private final Logger logger = (Logger) LoggerFactory.getLogger(EndpointLifecycleTransitionRecorder.class);
    private final ListAppender<ILoggingEvent> listAppender = new ListAppender<>();
    private final Appender<ILoggingEvent> failingAppender = Mockito.mock();
    private final SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
    private final EndpointLifecycleTransitionRecorder endpointLifecycleTransitionRecorder = new EndpointLifecycleTransitionRecorder(this.simpleMeterRegistry);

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
    void recordsOneLogLineAndOneCountWithoutTheActorOrTheReason() {
        this.endpointLifecycleTransitionRecorder.recordTransition(ENDPOINT_LIFECYCLE_TRANSITION);

        this.assertSingleCount();
        Assertions.assertThat(this.listAppender.list).singleElement().satisfies(loggingEvent -> assertLog(loggingEvent, Level.INFO, TRANSITION_MESSAGE));
    }

    @Test
    void writesOneFixedWarningWhenTheCounterFails() {
        new EndpointLifecycleTransitionRecorder(MeterRegistryFixtures.failing()).recordTransition(ENDPOINT_LIFECYCLE_TRANSITION);

        Assertions.assertThat(this.listAppender.list).satisfiesExactly(loggingEvent -> assertLog(loggingEvent, Level.INFO, TRANSITION_MESSAGE), loggingEvent -> assertLog(loggingEvent, Level.WARN, "Endpoint lifecycle transition metric was not recorded"));
    }

    @Test
    void countsTheTransitionWhenTheLogFails() {
        this.failLogging();

        this.endpointLifecycleTransitionRecorder.recordTransition(ENDPOINT_LIFECYCLE_TRANSITION);

        this.assertSingleCount();
    }

    @Test
    void returnsNormallyWhenTheCounterAndTheLogFail() {
        this.failLogging();

        Assertions.assertThatCode(() -> new EndpointLifecycleTransitionRecorder(MeterRegistryFixtures.failing()).recordTransition(ENDPOINT_LIFECYCLE_TRANSITION)).doesNotThrowAnyException();
    }

    private void failLogging() {
        Mockito.doThrow(new IllegalStateException("private log detail")).when(this.failingAppender).doAppend(Mockito.any());
        this.logger.addAppender(this.failingAppender);
    }

    private void assertSingleCount() {
        Assertions.assertThat(this.simpleMeterRegistry.getMeters()).singleElement().extracting(Meter::getId).satisfies(id -> {
            Assertions.assertThat(id.getName()).isEqualTo(COUNTER_NAME);
            Assertions.assertThat(id.getTags()).containsExactlyInAnyOrder(Tag.of("from", "AUTOMATICALLY_DISABLED"), Tag.of("to", "RECOVERING"));
        });
        Assertions.assertThat(this.simpleMeterRegistry.get(COUNTER_NAME).counter().count()).isEqualTo(1.0D);
    }

    private static void assertLog(ILoggingEvent loggingEvent, Level level, String message) {
        Assertions.assertThat(loggingEvent.getLevel()).isEqualTo(level);
        Assertions.assertThat(loggingEvent.getFormattedMessage()).isEqualTo(message);
        Assertions.assertThat(loggingEvent.getThrowableProxy()).isNull();
    }
}
