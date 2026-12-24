package gregor.service;

import gregor.avro.WebhookEvent;
import gregor.component.EndpointCircuitBreakerTransitionRecorder;
import gregor.component.WebhookDeferralRecorder;
import gregor.component.WebhookEventPublisher;
import gregor.config.CircuitBreakerPropertiesFixtures;
import gregor.dto.RetryPublication;
import gregor.dto.WebhookRouteMessage;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.exception.CircuitBreakerReadInterruptedException;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.repository.EndpointHealthRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;

class WebhookDeferralServiceTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final Instant OPENED_AT = Instant.parse("2026-01-01T00:00:00Z");
    private static final Instant DECIDED_AT = Instant.parse("2026-01-01T12:00:00Z");
    private static final Instant OPEN_UNTIL = Instant.parse("2026-01-01T12:00:30Z");
    private static final WebhookEvent INITIAL_WEBHOOK_EVENT = event(0, 0, 0, 0, null, null);

    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = Mockito.mock(EndpointCircuitBreakerRepository.class);
    private final WebhookEventPublisher webhookEventPublisher = Mockito.mock(WebhookEventPublisher.class);
    private final WebhookDeferralRecorder webhookDeferralRecorder = Mockito.mock(WebhookDeferralRecorder.class);
    private final Clock clock = Mockito.mock(Clock.class);
    private final WebhookDeferralService webhookDeferralService = new WebhookDeferralService(
            new EndpointCircuitBreakerService(this.endpointCircuitBreakerRepository, Mockito.mock(EndpointHealthRepository.class), Mockito.mock(EndpointCircuitBreakerTransitionRecorder.class), CircuitBreakerPropertiesFixtures.create()),
            this.webhookEventPublisher,
            this.webhookDeferralRecorder,
            this.clock
    );

    @AfterEach
    void clearInterruption() {
        Thread.interrupted();
    }

    @ParameterizedTest
    @CsvSource({
            "2026-01-02T00:00:00Z, webhook-events-retry-1h, 2026-01-01T13:00:00Z",
            "2026-01-01T13:00:00.001Z, webhook-events-retry-1h, 2026-01-01T13:00:00Z",
            "2026-01-01T13:00:00Z, webhook-events-retry-1h, 2026-01-01T13:00:00Z",
            "2026-01-01T12:59:59.999Z, webhook-events-retry-10m, 2026-01-01T12:10:00Z",
            "2026-01-01T12:25:00Z, webhook-events-retry-10m, 2026-01-01T12:10:00Z",
            "2026-01-01T12:10:00Z, webhook-events-retry-10m, 2026-01-01T12:10:00Z",
            "2026-01-01T12:09:59.999Z, webhook-events-retry-1m, 2026-01-01T12:01:00Z",
            "2026-01-01T12:01:00Z, webhook-events-retry-1m, 2026-01-01T12:01:00Z",
            "2026-01-01T12:00:59.999Z, webhook-events-retry-1m, 2026-01-01T12:00:59.999Z",
            "2026-01-01T12:00:00.001Z, webhook-events-retry-1m, 2026-01-01T12:00:00.001Z"
    })
    void selectsTheTopicAndEligibilityFromTheRemainingCooldown(Instant openUntil, String expectedTopic, Instant expectedNextEligibleAt) {
        this.returnBreaker(openUntil);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).contains(new RetryPublication(expectedTopic, WebhookEvent.newBuilder(INITIAL_WEBHOOK_EVENT).setNextEligibleAt(expectedNextEligibleAt).build()));
    }

    @ParameterizedTest
    @CsvSource({
            "2026-01-01T13:00:00.001Z, webhook-events-retry-1h, 2026-01-01T13:00:00Z",
            "2026-01-01T13:00:00Z, webhook-events-retry-10m, 2026-01-01T12:10:00Z",
            "2026-01-01T12:10:00.001Z, webhook-events-retry-10m, 2026-01-01T12:10:00Z",
            "2026-01-01T12:01:00.001Z, webhook-events-retry-1m, 2026-01-01T12:01:00Z",
            "2026-01-01T12:01:00Z, webhook-events-retry-1m, 2026-01-01T12:01:00Z"
    })
    void keepsMillisecondEligibilityWithinTheCooldownForASubMillisecondClock(Instant openUntil, String expectedTopic, Instant expectedNextEligibleAt) {
        this.returnBreaker(openUntil);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT.plusNanos(999_999));

        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).hasValueSatisfying(retryPublication -> {
            Assertions.assertThat(retryPublication.topic()).isEqualTo(expectedTopic);
            Assertions.assertThat(retryPublication.webhookEvent().getNextEligibleAt()).isEqualTo(expectedNextEligibleAt).isBeforeOrEqualTo(openUntil);
        });
    }

    @Test
    void usesOneClockReadingForTheStateAndTheDestination() {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(OPEN_UNTIL.minusMillis(1), OPEN_UNTIL.plusSeconds(60));

        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).contains(new RetryPublication("webhook-events-retry-1m", WebhookEvent.newBuilder(INITIAL_WEBHOOK_EVENT).setNextEligibleAt(OPEN_UNTIL).build()));

        Mockito.verify(this.clock).instant();
        Mockito.verifyNoMoreInteractions(this.clock);
    }

    @ParameterizedTest
    @ValueSource(strings = {"2026-01-01T12:00:30Z", "2026-01-01T12:00:30.001Z", "2026-01-02T12:00:00Z"})
    void deliversAHalfOpenEndpoint(Instant now) {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(now);

        this.assertDelivered();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deliversAnEndpointWithoutABreakerRowOrWithAClosedBreaker(boolean stored) {
        Optional<EndpointCircuitBreaker> endpointCircuitBreaker = stored ? Optional.of(EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 2L, OPENED_AT)) : Optional.empty();
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenReturn(endpointCircuitBreaker);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        this.assertDelivered();
    }

    @ParameterizedTest
    @CsvSource({
            "0, 0, 0, 0, , ",
            "1, 1, 0, 0, 2026-01-01T11:59:00Z, ",
            "3, 3, 0, 0, 2026-01-01T11:59:00Z, ",
            "0, 4, 1, 4, , 00000000-0000-0000-0000-000000000077",
            "2, 6, 1, 4, 2026-01-01T11:59:00Z, 00000000-0000-0000-0000-000000000077"
    })
    void changesOnlyTheEligibilityOfInitialRetriedAndReplayedEvents(int retryCount, int deliveryAttemptCount, int replayCount, int generationStartAttemptCount, Instant nextEligibleAt, String replayCommandId) {
        this.returnBreaker(OPEN_UNTIL);
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        Optional<RetryPublication> retryPublication = this.plan(event(retryCount, deliveryAttemptCount, replayCount, generationStartAttemptCount, nextEligibleAt, replayCommandId));

        Assertions.assertThat(retryPublication).contains(new RetryPublication("webhook-events-retry-1m", event(retryCount, deliveryAttemptCount, replayCount, generationStartAttemptCount, OPEN_UNTIL, replayCommandId)));
    }

    @Test
    void deliversOnceWithOneReportWhenTheBreakerReadFails() {
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("Endpoint circuit breaker read failed"));
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).isEmpty();

        Mockito.verify(this.endpointCircuitBreakerRepository).findCurrentByKey(ENDPOINT_HEALTH_KEY);
        Mockito.verify(this.webhookDeferralRecorder).recordUnreadableState(INITIAL_WEBHOOK_EVENT);
        Mockito.verifyNoMoreInteractions(this.endpointCircuitBreakerRepository, this.webhookDeferralRecorder);
    }

    @ParameterizedTest
    @CsvSource({
            "tenant-1, 00000000-0000-0000-0000-000000000002",
            "00000000-0000-0000-0000-000000000001, endpoint-1",
            "'', 00000000-0000-0000-0000-000000000002",
            "00000000-0000-0000-0000-000000000001, 0-0-0-0-2"
    })
    void deliversWithOneReportAndWithoutAReadForAnIdentityThatIsNotAUuid(String tenantId, String endpointId) {
        WebhookEvent webhookEvent = WebhookEvent.newBuilder(INITIAL_WEBHOOK_EVENT).setTenantId(tenantId).setEndpointId(endpointId).build();
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);

        Assertions.assertThat(this.plan(webhookEvent)).isEmpty();

        Mockito.verify(this.webhookDeferralRecorder).recordUnreadableState(webhookEvent);
        Mockito.verifyNoMoreInteractions(this.webhookDeferralRecorder);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerRepository);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void failsAnInterruptedReadWithoutAReport(boolean interruptedBeforeRead, boolean readFails) {
        Mockito.when(this.clock.instant()).thenReturn(DECIDED_AT);
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> {
            if (!interruptedBeforeRead) {
                Thread.currentThread().interrupt();
            }
            if (readFails) {
                throw new IllegalStateException("Endpoint circuit breaker read failed");
            }
            return Optional.of(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, OPENED_AT, OPEN_UNTIL));
        });
        if (interruptedBeforeRead) {
            Thread.currentThread().interrupt();
        }

        Throwable throwable = Assertions.catchThrowable(() -> this.plan(INITIAL_WEBHOOK_EVENT));
        boolean interrupted = Thread.interrupted();

        Assertions.assertThat(throwable).isExactlyInstanceOf(CircuitBreakerReadInterruptedException.class).hasMessage("Circuit breaker read was interrupted").hasNoCause();
        Assertions.assertThat(interrupted).isTrue();
        Mockito.verifyNoInteractions(this.webhookEventPublisher, this.webhookDeferralRecorder);
    }

    @Test
    void recordsADeferralAfterItsPublication() {
        RetryPublication retryPublication = new RetryPublication("webhook-events-retry-10m", INITIAL_WEBHOOK_EVENT);

        this.webhookDeferralService.publishDeferral(retryPublication);

        InOrder inOrder = Mockito.inOrder(this.webhookEventPublisher, this.webhookDeferralRecorder);
        inOrder.verify(this.webhookEventPublisher).publish("webhook-events-retry-10m", INITIAL_WEBHOOK_EVENT);
        inOrder.verify(this.webhookDeferralRecorder).recordDeferral(retryPublication);
        inOrder.verifyNoMoreInteractions();
    }

    @Test
    void reportsAFailedPublicationWithoutItsCauseOrARecord() {
        Mockito.doThrow(new IllegalStateException("private broker detail")).when(this.webhookEventPublisher).publish("webhook-events-retry-1h", INITIAL_WEBHOOK_EVENT);

        Assertions.assertThatThrownBy(() -> this.webhookDeferralService.publishDeferral(new RetryPublication("webhook-events-retry-1h", INITIAL_WEBHOOK_EVENT)))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("Deferral publication failed [topic=webhook-events-retry-1h]")
                .hasNoCause();

        Mockito.verifyNoInteractions(this.webhookDeferralRecorder);
    }

    private void assertDelivered() {
        Assertions.assertThat(this.plan(INITIAL_WEBHOOK_EVENT)).isEmpty();
        Mockito.verifyNoInteractions(this.webhookEventPublisher, this.webhookDeferralRecorder);
    }

    private Optional<RetryPublication> plan(WebhookEvent webhookEvent) {
        return this.webhookDeferralService.planDeferral(new WebhookRouteMessage(webhookEvent, null));
    }

    private void returnBreaker(Instant openUntil) {
        Mockito.when(this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(EndpointCircuitBreakerFixtures.open(ENDPOINT_HEALTH_KEY, 1L, OPENED_AT, openUntil)));
    }

    private static WebhookEvent event(int retryCount, int deliveryAttemptCount, int replayCount, int generationStartAttemptCount, Instant nextEligibleAt, String replayCommandId) {
        return new WebhookEvent(
                "00000000-0000-0000-0000-000000000003",
                "order.created",
                ENDPOINT_HEALTH_KEY.tenantId().toString(),
                ENDPOINT_HEALTH_KEY.endpointId().toString(),
                Instant.parse("2026-01-01T11:00:00Z"),
                ByteBuffer.wrap(new byte[]{0, -1, 10, 32}),
                retryCount,
                nextEligibleAt,
                deliveryAttemptCount,
                replayCount,
                generationStartAttemptCount,
                replayCommandId
        );
    }
}
