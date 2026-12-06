package gregor.repository;

import gregor.dto.DeliveryKey;
import gregor.entity.DeadLetterOccurrence;

import java.util.Optional;
import java.util.UUID;

public interface DeadLetterOccurrenceOperations extends FirstWriteMethods<DeadLetterOccurrence> {

    Optional<DeadLetterOccurrence> findById(UUID occurrenceId);

    Optional<DeadLetterOccurrence> findByDeliveryKeyAndReplayCount(DeliveryKey deliveryKey, int replayCount);

    Optional<DeadLetterOccurrence> findLatestByDeliveryKey(DeliveryKey deliveryKey);
}
