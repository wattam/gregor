package gregor.component;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.read.ListAppender;
import gregor.avro.WebhookEvent;
import gregor.dto.RetryPublication;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

class WebhookDeferralRecorderTests {

    private static final String COUNTER_NAME = "gregor.webhook.delivery.deferrals";
    private static final WebhookEvent WEBHOOK_EVENT = new WebhookEvent(
            "00000000-0000-0000-0000-000000000003",
            "private-event-type",
            "00000000-0000-0000-0000-000000000001",
            "00000000-0000-0000-0000-000000000002",
            Instant.parse("2026-01-01T11:00:00Z"),
            ByteBuffer.wrap("private payload".getBytes(StandardCharsets.UTF_8)),
            2,
            Instant.parse("2026-01-01T12:10:00.123Z"),
            6,
            1,
            4,
            "00000000-0000-0000-0000-000000000077"
    );
    private static final String DEFERRAL_MESSAGE = "Webhook delivery deferred [eventId=00000000-0000-0000-0000-000000000003] [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002]"
            + " [retryCount=2] [replayCount=1] [topic=webhook-events-retry-10m] [nextEligibleAt=2026-01-01T12:10:00.123Z]";
    private static final String UNREADABLE_MESSAGE = "Endpoint circuit breaker state is unreadable, delivering as CLOSED [eventId=00000000-0000-0000-0000-000000000003]"
            + " [tenantId=00000000-0000-0000-0000-000000000001] [endpointId=00000000-0000-0000-0000-000000000002]";

    @SuppressWarnings("LoggerInitializedWithForeignClass")
    private final Logger logger = (Logger) LoggerFactory.getLogger(WebhookDeferralRecorder.class);
    private final ListAppender<ILoggingEvent> listAppender = new ListAppender<>();
    private final Appender<ILoggingEvent> failingAppender = Mockito.mock();
    private final SimpleMeterRegistry simpleMeterRegistry = new SimpleMeterRegistry();
    private final WebhookDeferralRecorder webhookDeferralRecorder = new WebhookDeferralRecorder(this.simpleMeterRegistry);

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
    @ValueSource(strings = {"webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h"})
    void countsEachDeferralOnceWithOnlyTheDestinationTopic(String topic) {
        this.webhookDeferralRecorder.recordDeferral(new RetryPublication(topic, WEBHOOK_EVENT));

        this.assertOneDeferral(topic);
    }

    @Test
    void writesOneInformationLineForEachDeferral() {
        this.webhookDeferralRecorder.recordDeferral(new RetryPublication("webhook-events-retry-10m", WEBHOOK_EVENT));

        Assertions.assertThat(this.listAppender.list).singleElement().satisfies(loggingEvent -> assertLog(loggingEvent, Level.INFO, DEFERRAL_MESSAGE));
    }

    @Test
    void writesOneWarningAndCountsNothingForUnreadableState() {
        this.webhookDeferralRecorder.recordUnreadableState(WEBHOOK_EVENT);

        Assertions.assertThat(this.listAppender.list).singleElement().satisfies(loggingEvent -> assertLog(loggingEvent, Level.WARN, UNREADABLE_MESSAGE));
        Assertions.assertThat(this.simpleMeterRegistry.getMeters()).isEmpty();
    }

    @Test
    void writesOneFixedWarningWhenTheCounterFails() {
        new WebhookDeferralRecorder(failingMeterRegistry()).recordDeferral(new RetryPublication("webhook-events-retry-10m", WEBHOOK_EVENT));

        Assertions.assertThat(this.listAppender.list).satisfiesExactly(
                loggingEvent -> assertLog(loggingEvent, Level.INFO, DEFERRAL_MESSAGE),
                loggingEvent -> assertLog(loggingEvent, Level.WARN, "Webhook delivery deferral metric was not recorded")
        );
    }

    @Test
    void countsTheDeferralWhenTheLogFails() {
        this.failLogging();

        this.webhookDeferralRecorder.recordDeferral(new RetryPublication("webhook-events-retry-1m", WEBHOOK_EVENT));

        this.assertOneDeferral("webhook-events-retry-1m");
    }

    @Test
    void returnsNormallyWhenEveryRecordingFails() {
        this.failLogging();
        WebhookDeferralRecorder failingWebhookDeferralRecorder = new WebhookDeferralRecorder(failingMeterRegistry());

        Assertions.assertThatCode(() -> failingWebhookDeferralRecorder.recordDeferral(new RetryPublication("webhook-events-retry-1m", WEBHOOK_EVENT))).doesNotThrowAnyException();
        Assertions.assertThatCode(() -> failingWebhookDeferralRecorder.recordUnreadableState(WEBHOOK_EVENT)).doesNotThrowAnyException();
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

    private void assertOneDeferral(String topic) {
        Assertions.assertThat(this.simpleMeterRegistry.getMeters()).singleElement().extracting(Meter::getId).satisfies(id -> {
            Assertions.assertThat(id.getName()).isEqualTo(COUNTER_NAME);
            Assertions.assertThat(id.getTags()).containsExactly(Tag.of("topic", topic));
        });
        Assertions.assertThat(this.simpleMeterRegistry.get(COUNTER_NAME).counter().count()).isEqualTo(1.0D);
    }

    private static void assertLog(ILoggingEvent loggingEvent, Level level, String message) {
        Assertions.assertThat(loggingEvent.getLevel()).isEqualTo(level);
        Assertions.assertThat(loggingEvent.getFormattedMessage()).isEqualTo(message);
        Assertions.assertThat(loggingEvent.getThrowableProxy()).isNull();
    }
}
