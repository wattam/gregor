package gregor.component;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

class EndpointProbeRecorderTests {

    private static final String COUNTER_NAME = "gregor.endpoint.circuit.breaker.probes";
    private static final WebhookEvent WEBHOOK_EVENT = WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 2, null);

    @SuppressWarnings("LoggerInitializedWithForeignClass")
    private final Logger logger = (Logger) LoggerFactory.getLogger(EndpointProbeRecorder.class);
    private final Appender<ILoggingEvent> failingAppender = Mockito.mock();
    private final SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
    private final EndpointProbeRecorder endpointProbeRecorder = new EndpointProbeRecorder(this.simpleMeterRegistry);

    @AfterEach
    void releaseLogs() {
        this.logger.detachAppender(this.failingAppender);
        this.logger.setLevel(null);
    }

    @Test
    void countsEachConfirmedClaimOnceWithoutTags() {
        this.endpointProbeRecorder.recordConfirmedClaim(WEBHOOK_EVENT);
        this.assertCount(1.0D);

        this.endpointProbeRecorder.recordConfirmedClaim(WEBHOOK_EVENT);
        this.assertCount(2.0D);
    }

    @Test
    void countsNothingForAnUnconfirmedClaim() {
        this.endpointProbeRecorder.recordUnconfirmedClaim(WEBHOOK_EVENT);

        Assertions.assertThat(this.simpleMeterRegistry.getMeters()).isEmpty();
    }

    @Test
    void countsTheConfirmedClaimWhenTheLogFails() {
        this.failLogging();

        this.endpointProbeRecorder.recordConfirmedClaim(WEBHOOK_EVENT);

        this.assertCount(1.0D);
    }

    @Test
    void returnsNormallyWhenEveryRecordingFails() {
        this.failLogging();
        EndpointProbeRecorder failingEndpointProbeRecorder = new EndpointProbeRecorder(MeterRegistryFixtures.failing());

        Assertions.assertThatCode(() -> failingEndpointProbeRecorder.recordConfirmedClaim(WEBHOOK_EVENT)).doesNotThrowAnyException();
        Assertions.assertThatCode(() -> failingEndpointProbeRecorder.recordUnconfirmedClaim(WEBHOOK_EVENT)).doesNotThrowAnyException();
    }

    private void failLogging() {
        Mockito.doThrow(new IllegalStateException("private log detail")).when(this.failingAppender).doAppend(Mockito.any());
        this.logger.setLevel(Level.INFO);
        this.logger.addAppender(this.failingAppender);
    }

    private void assertCount(double expectedCount) {
        Assertions.assertThat(this.simpleMeterRegistry.getMeters()).singleElement().extracting(Meter::getId).satisfies(id -> {
            Assertions.assertThat(id.getName()).isEqualTo(COUNTER_NAME);
            Assertions.assertThat(id.getTags()).isEmpty();
        });
        Assertions.assertThat(this.simpleMeterRegistry.get(COUNTER_NAME).counter().count()).isEqualTo(expectedCount);
    }
}
