package gregor.service;

import com.datastax.oss.driver.api.core.cql.Row;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.WebhookEventPublisher;
import gregor.config.OfflineKafkaTest;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.ReplayCommand;
import gregor.repository.ReplayCommandRepository;
import org.apache.kafka.common.errors.InterruptException;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Clock;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class ReplayRelayServiceTests {

    private static final String TOPIC = "webhook-events";
    private static final Instant ACKNOWLEDGED_AT = Instant.parse("2026-12-05T12:00:00Z");
    private static final DeliveryKey DELIVERY_KEY = new DeliveryKey(UUID.fromString(WebhookEnvelopeFixtures.TENANT_ID), UUID.fromString(WebhookEnvelopeFixtures.EVENT_ID), UUID.fromString(WebhookEnvelopeFixtures.ENDPOINT_ID));
    private static final UUID COMMAND_ID = UUID.fromString("cccccccc-cccc-cccc-cccc-cccccccccccc");

    @Autowired
    private ReplayRelayService replayRelayService;
    @MockitoBean
    private ReplayCommandRepository replayCommandRepository;
    @MockitoBean
    private WebhookEnvelopeCodec webhookEnvelopeCodec;
    @MockitoBean
    private WebhookEventPublisher webhookEventPublisher;
    @MockitoSpyBean
    private Clock clock;

    @ParameterizedTest
    @ValueSource(strings = {
            "tenantId",
            "eventId",
            "endpointId",
            "replayCount",
            "deliveryAttemptCount",
            "generationStartAttemptCount"
    })
    void leavesInvalidEnvelopePendingAndProcessesTheNextCommand(String mismatchedField) {
        Row invalidRow = Mockito.mock(Row.class);
        Row validRow = Mockito.mock(Row.class);
        ReplayCommand invalidCommand = command(new StoredWebhookEnvelope(17, new byte[]{1}));
        UUID laterCommandId = UUID.fromString("dddddddd-dddd-dddd-dddd-dddddddddddd");
        ReplayCommand validCommand = new ReplayCommand(UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-ffffffffffff"), laterCommandId, DELIVERY_KEY, 3, 4, 11, new StoredWebhookEnvelope(17, new byte[]{2}));
        WebhookEvent laterSource = WebhookEvent.newBuilder(sourceEvent()).setReplayCount(3).setGenerationStartAttemptCount(7).setDeliveryAttemptCount(11).build();
        WebhookEvent invalidEvent = sourceEvent();
        Object invalidValue = switch (mismatchedField) {
            case "replayCount" -> 1;
            case "deliveryAttemptCount" -> 5;
            case "generationStartAttemptCount" -> -1;
            default -> "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
        };
        invalidEvent.put(WebhookEvent.getClassSchema().getField(mismatchedField).pos(), invalidValue);
        Mockito.when(this.replayCommandRepository.pendingRows()).thenReturn(List.of(invalidRow, validRow));
        Mockito.when(this.replayCommandRepository.readPending(invalidRow)).thenReturn(invalidCommand);
        Mockito.when(this.replayCommandRepository.readPending(validRow)).thenReturn(validCommand);
        Mockito.when(this.webhookEnvelopeCodec.decode(invalidCommand.storedWebhookEnvelope())).thenReturn(invalidEvent);
        Mockito.when(this.webhookEnvelopeCodec.decode(validCommand.storedWebhookEnvelope())).thenReturn(laterSource);
        Mockito.when(this.clock.instant()).thenReturn(ACKNOWLEDGED_AT);

        this.replayRelayService.relayPending();

        InOrder inOrder = Mockito.inOrder(this.webhookEventPublisher, this.replayCommandRepository);
        ArgumentCaptor<WebhookEvent> webhookEventCaptor = ArgumentCaptor.forClass(WebhookEvent.class);
        inOrder.verify(this.webhookEventPublisher).publish(Mockito.eq(TOPIC), webhookEventCaptor.capture());
        inOrder.verify(this.replayCommandRepository).markPublished(validCommand, ACKNOWLEDGED_AT);
        Mockito.verify(this.replayCommandRepository, Mockito.never()).markPublished(Mockito.eq(invalidCommand), Mockito.any());
        Mockito.verifyNoMoreInteractions(this.webhookEventPublisher);
        WebhookEvent replayEvent = webhookEventCaptor.getValue();
        Assertions.assertThat(replayEvent.getDeliveryAttemptCount()).isEqualTo(11);
        Assertions.assertThat(replayEvent.getGenerationStartAttemptCount()).isEqualTo(11);
        Assertions.assertThat(replayEvent.getReplayCount()).isEqualTo(4);
        Assertions.assertThat(replayEvent.getReplayCommandId()).isEqualTo("dddddddd-dddd-dddd-dddd-dddddddddddd");
        Assertions.assertThat(replayEvent.getRetryCount()).isZero();
        Assertions.assertThat(replayEvent.getNextEligibleAt()).isNull();
    }

    @Test
    void leavesUnacknowledgedCommandsPendingAndRestoresTheInterruptWithoutReadingAnotherRow() {
        Row firstRow = Mockito.mock(Row.class);
        Row laterRow = Mockito.mock(Row.class);
        ReplayCommand replayCommand = command(new StoredWebhookEnvelope(17, new byte[]{1}));
        Mockito.when(this.replayCommandRepository.pendingRows()).thenReturn(List.of(firstRow, laterRow));
        Mockito.when(this.replayCommandRepository.readPending(firstRow)).thenReturn(replayCommand);
        Mockito.when(this.webhookEnvelopeCodec.decode(replayCommand.storedWebhookEnvelope())).thenReturn(sourceEvent());
        InterruptException interruptException = new InterruptException("private broker interrupt");
        Thread.interrupted();
        Mockito.doThrow(new IllegalStateException(interruptException)).when(this.webhookEventPublisher).publish(Mockito.eq(TOPIC), Mockito.any(WebhookEvent.class));

        try {
            this.replayRelayService.relayPending();

            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
            Mockito.verify(this.replayCommandRepository, Mockito.never()).markPublished(Mockito.any(), Mockito.any());
            Mockito.verify(this.replayCommandRepository, Mockito.never()).readPending(laterRow);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void leavesRowAndPageFailuresRecoverableAndPublishesOnlyOnALaterSuccessfulScan() {
        Row unreadableRow = Mockito.mock(Row.class);
        Row validRow = Mockito.mock(Row.class);
        ReplayCommand validCommand = command(new StoredWebhookEnvelope(17, new byte[]{2}));
        Mockito.when(this.replayCommandRepository.pendingRows()).thenReturn(rowsWithFailedNextPage(unreadableRow)).thenReturn(List.of(unreadableRow, validRow));
        Mockito.when(this.replayCommandRepository.readPending(unreadableRow)).thenThrow(new IllegalStateException("private row failure"));
        Mockito.when(this.replayCommandRepository.readPending(validRow)).thenReturn(validCommand);
        Mockito.when(this.webhookEnvelopeCodec.decode(validCommand.storedWebhookEnvelope())).thenReturn(sourceEvent());
        Mockito.when(this.clock.instant()).thenReturn(ACKNOWLEDGED_AT);

        this.replayRelayService.relayPending();
        Mockito.verifyNoInteractions(this.webhookEventPublisher);

        this.replayRelayService.relayPending();
        Mockito.verify(this.webhookEventPublisher).publish(Mockito.eq(TOPIC), Mockito.any(WebhookEvent.class));
        Mockito.verify(this.replayCommandRepository).markPublished(validCommand, ACKNOWLEDGED_AT);
    }

    private static Iterable<Row> rowsWithFailedNextPage(Row unreadableRow) {
        return () -> new Iterator<>() {
            private boolean first = true;

            @Override
            public boolean hasNext() {
                if (this.first) {
                    return true;
                }
                throw new IllegalStateException("private page fetch failure");
            }

            @Override
            public Row next() {
                this.first = false;
                return unreadableRow;
            }
        };
    }

    private static ReplayCommand command(StoredWebhookEnvelope storedWebhookEnvelope) {
        return new ReplayCommand(UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"), COMMAND_ID, DELIVERY_KEY, 0, 1, 4, storedWebhookEnvelope);
    }

    private static WebhookEvent sourceEvent() {
        return WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 0, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT);
    }
}
