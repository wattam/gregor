package gregor.component;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.read.ListAppender;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.stream.Stream;

class EndpointCircuitBreakerTransitionRecorderTests {

    private static final String COUNTER_NAME = "gregor.endpoint.circuit.breaker.transitions";
    private static final String MESSAGE_PREFIX = "Endpoint circuit breaker transition [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002] ";
    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final Instant OPENED_AT = Instant.parse("2026-01-01T12:04:00Z");
    private static final EndpointCircuitBreaker OPEN_ENDPOINT_CIRCUIT_BREAKER = EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, OPENED_AT, OPENED_AT.plusSeconds(60));

    @SuppressWarnings("LoggerInitializedWithForeignClass")
    private final Logger logger = (Logger) LoggerFactory.getLogger(EndpointCircuitBreakerTransitionRecorder.class);
    private final ListAppender<ILoggingEvent> listAppender = new ListAppender<>();
    private final Appender<ILoggingEvent> failingAppender = Mockito.mock();
    private final SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
    private final EndpointCircuitBreakerTransitionRecorder endpointCircuitBreakerTransitionRecorder = new EndpointCircuitBreakerTransitionRecorder(this.simpleMeterRegistry);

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

    @ParameterizedTest
    @MethodSource("transitions")
    void recordsOneCountAndOneLineForEachTransition(@Nullable EndpointCircuitBreaker storedEndpointCircuitBreaker, EndpointCircuitBreaker updatedEndpointCircuitBreaker, String from, String to) {
        this.endpointCircuitBreakerTransitionRecorder.recordTransition(storedEndpointCircuitBreaker, updatedEndpointCircuitBreaker);

        this.assertSingleTransition(from, to);
        Assertions.assertThat(this.listAppender.list).singleElement().satisfies(loggingEvent -> assertLog(loggingEvent, Level.INFO, MESSAGE_PREFIX + "[from=" + from + "] [to=" + to + "]"));
    }

    private static Stream<Arguments> transitions() {
        Instant recoveredAt = OPENED_AT.plusSeconds(70);
        EndpointCircuitBreaker closedEndpointCircuitBreaker = EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 2L, recoveredAt);
        return Stream.of(
                Arguments.of(null, OPEN_ENDPOINT_CIRCUIT_BREAKER, "CLOSED", "OPEN"),
                Arguments.of(closedEndpointCircuitBreaker, EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 3L, recoveredAt.plusSeconds(60), recoveredAt.plusSeconds(120)), "CLOSED", "OPEN"),
                Arguments.of(OPEN_ENDPOINT_CIRCUIT_BREAKER, EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 2L, recoveredAt, recoveredAt.plusSeconds(60)), "HALF_OPEN", "OPEN"),
                Arguments.of(OPEN_ENDPOINT_CIRCUIT_BREAKER, closedEndpointCircuitBreaker, "HALF_OPEN", "CLOSED")
        );
    }

    @Test
    void writesOneFixedWarningWhenTheCounterFails() {
        new EndpointCircuitBreakerTransitionRecorder(failingMeterRegistry()).recordTransition(null, OPEN_ENDPOINT_CIRCUIT_BREAKER);

        Assertions.assertThat(this.listAppender.list).satisfiesExactly(
                loggingEvent -> assertLog(loggingEvent, Level.INFO, MESSAGE_PREFIX + "[from=CLOSED] [to=OPEN]"),
                loggingEvent -> assertLog(loggingEvent, Level.WARN, "Endpoint circuit breaker transition metric was not recorded")
        );
    }

    @Test
    void countsTheTransitionWhenTheLogFails() {
        this.failLogging();

        this.endpointCircuitBreakerTransitionRecorder.recordTransition(null, OPEN_ENDPOINT_CIRCUIT_BREAKER);

        this.assertSingleTransition("CLOSED", "OPEN");
    }

    @Test
    void returnsNormallyWhenTheCounterAndTheLogFail() {
        this.failLogging();

        Assertions.assertThatCode(() -> new EndpointCircuitBreakerTransitionRecorder(failingMeterRegistry()).recordTransition(null, OPEN_ENDPOINT_CIRCUIT_BREAKER)).doesNotThrowAnyException();
    }

    private void failLogging() {
        Mockito.doThrow(new IllegalStateException("private log detail")).when(this.failingAppender).doAppend(Mockito.any());
        this.logger.addAppender(this.failingAppender);
    }

    private static MeterRegistry failingMeterRegistry() {
        return Mockito.mock(
                MeterRegistry.class,
                _ -> {
                    throw new IllegalStateException("private metric detail");
                }
        );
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
}
