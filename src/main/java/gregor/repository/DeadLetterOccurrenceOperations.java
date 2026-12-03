package gregor.repository;

import gregor.entity.DeadLetterOccurrence;

import java.util.Optional;
import java.util.UUID;

public interface DeadLetterOccurrenceOperations extends FirstWriteMethods<DeadLetterOccurrence> {

    Optional<DeadLetterOccurrence> findById(UUID occurrenceId);

    Optional<DeadLetterOccurrence> findByEventIdAndReplayCount(UUID eventId, int replayCount);

    Optional<DeadLetterOccurrence> findFirstByEventIdOrderByReplayCountDesc(UUID eventId);
}
