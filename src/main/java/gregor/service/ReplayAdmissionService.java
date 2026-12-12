package gregor.service;

import gregor.component.KafkaPublicationBudget;
import gregor.config.properties.WebhookProperties;
import gregor.dto.ReplayAcceptedResponse;
import gregor.entity.DeadLetterOccurrence;
import gregor.exception.ReplayAdmissionException;
import gregor.exception.ReplayAdmissionException.Reason;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.ReplayCommandRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class ReplayAdmissionService {

    private final DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;
    private final ReplayCommandRepository replayCommandRepository;
    private final DeadLetterRetention deadLetterRetention;

    public ReplayAcceptedResponse admit(UUID occurrenceId) {
        DeadLetterOccurrence deadLetterOccurrence = this.lookup(occurrenceId).orElseThrow(() -> new ReplayAdmissionException(Reason.NOT_FOUND));
        Integer replayDatumSize = deadLetterOccurrence.replayDatumSize();
        if (Objects.isNull(replayDatumSize) || !KafkaPublicationBudget.fitsKafka(replayDatumSize)) {
            throw this.unrepresentableReplay(deadLetterOccurrence);
        }
        int nextReplayCount = this.nextReplayCount(deadLetterOccurrence);
        UUID replayCommandId = UUID.randomUUID();
        ReplayCommandRepository.Admission admission;
        try {
            admission = this.replayCommandRepository.admit(deadLetterOccurrence, replayCommandId, nextReplayCount);
        } catch (RuntimeException exception) {
            throw new ReplayAdmissionException(Reason.UNAVAILABLE);
        }
        return switch (admission) {
            case ACCEPTED -> new ReplayAcceptedResponse(deadLetterOccurrence.deliveryKey().eventId(), replayCommandId);
            case NOT_FOUND -> throw new ReplayAdmissionException(Reason.NOT_FOUND);
            case CONFLICT -> throw new ReplayAdmissionException(Reason.CONFLICT);
        };
    }

    private Optional<DeadLetterOccurrence> lookup(UUID occurrenceId) {
        try {
            return this.deadLetterOccurrenceRepository.findById(occurrenceId);
        } catch (RuntimeException exception) {
            throw new ReplayAdmissionException(Reason.UNAVAILABLE);
        }
    }

    private int nextReplayCount(DeadLetterOccurrence deadLetterOccurrence) {
        Integer deliveryAttemptCount = deadLetterOccurrence.deliveryAttemptCount();
        if (!Objects.equals(deadLetterOccurrence.replayCountersValid(), Boolean.TRUE) || Objects.isNull(deliveryAttemptCount) || deliveryAttemptCount < 0 || deliveryAttemptCount > Integer.MAX_VALUE - WebhookProperties.MAXIMUM_ATTEMPTS) {
            throw this.unrepresentableReplay(deadLetterOccurrence);
        }
        try {
            return Math.incrementExact(deadLetterOccurrence.replayCount());
        } catch (ArithmeticException exception) {
            throw this.unrepresentableReplay(deadLetterOccurrence);
        }
    }

    private ReplayAdmissionException unrepresentableReplay(DeadLetterOccurrence deadLetterOccurrence) {
        return new ReplayAdmissionException(this.deadLetterRetention.isRetained(deadLetterOccurrence.expiresAt()) ? Reason.UNAVAILABLE : Reason.NOT_FOUND);
    }
}
