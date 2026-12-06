package gregor.service;

import com.datastax.oss.driver.api.core.cql.Row;
import gregor.avro.ReplayEventRecord;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEvent;
import gregor.component.Interrupts;
import gregor.component.UuidParser;
import gregor.component.WebhookEventPublisher;
import gregor.dto.DeliveryKey;
import gregor.entity.ReplayCommand;
import gregor.repository.ReplayCommandRepository;
import gregor.route.WebhookRoute;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.Iterator;
import java.util.Objects;

@Slf4j
@Service
@RequiredArgsConstructor
public class ReplayRelayService {

    private static final String INVALID_ENVELOPE = "Invalid replay source envelope";

    private final ReplayCommandRepository replayCommandRepository;
    private final WebhookEnvelopeCodec webhookEnvelopeCodec;
    private final WebhookEventPublisher webhookEventPublisher;
    private final Clock clock;

    public void relayPending() {
        Thread thread = Thread.currentThread();
        if (thread.isInterrupted()) {
            return;
        }
        try {
            Iterator<Row> rows = this.replayCommandRepository.pendingRows().iterator();
            while (!thread.isInterrupted() && rows.hasNext()) {
                Row row = rows.next();
                if (thread.isInterrupted()) {
                    return;
                }
                this.relay(row);
            }
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            log.warn("Pending replay command read failed");
        }
    }

    private void relay(Row row) {
        ReplayCommand replayCommand = null;
        try {
            replayCommand = this.replayCommandRepository.readPending(row);
            WebhookEvent webhookEvent = this.createReplayEvent(replayCommand);
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            this.webhookEventPublisher.publish(WebhookRoute.WEBHOOK_EVENT_TOPIC, webhookEvent);
            if (!Thread.currentThread().isInterrupted()) {
                this.replayCommandRepository.markPublished(replayCommand, this.clock.instant());
            }
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            if (Objects.isNull(replayCommand)) {
                log.warn("Invalid pending replay command");
            } else {
                log.warn("Replay command processing failed [occurrenceId={}] [replayCommandId={}]", replayCommand.occurrenceId(), replayCommand.replayCommandId());
            }
        }
    }

    private WebhookEvent createReplayEvent(ReplayCommand replayCommand) {
        WebhookEvent sourceWebhookEvent = this.webhookEnvelopeCodec.decode(replayCommand.storedWebhookEnvelope());
        DeliveryKey deliveryKey = new DeliveryKey(
                UuidParser.parse(sourceWebhookEvent.getTenantId(), INVALID_ENVELOPE),
                UuidParser.parse(sourceWebhookEvent.getEventId(), INVALID_ENVELOPE),
                UuidParser.parse(sourceWebhookEvent.getEndpointId(), INVALID_ENVELOPE)
        );
        if (!WebhookAttemptState.hasValidCounters(sourceWebhookEvent)
                || !Objects.equals(replayCommand.deliveryKey(), deliveryKey)
                || sourceWebhookEvent.getReplayCount() != replayCommand.sourceReplayCount()
                || sourceWebhookEvent.getDeliveryAttemptCount() != replayCommand.deliveryAttemptCount()) {
            throw new IllegalArgumentException(INVALID_ENVELOPE);
        }
        return ReplayEventRecord.create(sourceWebhookEvent, replayCommand.replayCommandId(), replayCommand.replayCount());
    }
}
