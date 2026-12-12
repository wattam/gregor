package gregor.service;

import gregor.config.properties.KafkaTopicProperties;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.exception.ReplayAdmissionException;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.ReplayCommandRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

class ReplayAdmissionServiceTests {

    @ParameterizedTest
    @CsvSource({"-1, UNAVAILABLE", "0, NOT_FOUND", "1, NOT_FOUND"})
    void rejectsOversizedReplaysBeforeInsertionEvenWhenExpiryCrossesLookup(long offsetNanos, ReplayAdmissionException.Reason expectedReason) {
        Instant deadline = Instant.parse("2026-01-31T12:00:00Z");
        Clock clock = Clock.fixed(deadline.plusNanos(offsetNanos), ZoneOffset.UTC);
        DeadLetterRetention deadLetterRetention = new DeadLetterRetention(clock, new KafkaTopicProperties(12, 1, Duration.ofDays(7), Duration.ofDays(30)));
        DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = Mockito.mock(DeadLetterOccurrenceRepository.class);
        ReplayCommandRepository replayCommandRepository = Mockito.mock(ReplayCommandRepository.class);
        ReplayAdmissionService replayAdmissionService = new ReplayAdmissionService(deadLetterOccurrenceRepository, replayCommandRepository, deadLetterRetention);
        UUID occurrenceId = UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff");
        DeliveryKey deliveryKey = new DeliveryKey(UUID.randomUUID(), UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"), UUID.randomUUID());
        DeadLetterOccurrence deadLetterOccurrence = new DeadLetterOccurrence(occurrenceId, deliveryKey, 2, new StoredWebhookEnvelope(17, new byte[]{1}), 4, 1_049_472, true, deadline.minus(Duration.ofDays(30)), deadline);
        Mockito.when(deadLetterOccurrenceRepository.findById(occurrenceId)).thenReturn(Optional.of(deadLetterOccurrence));

        ReplayAdmissionException replayAdmissionException = Assertions.catchThrowableOfType(ReplayAdmissionException.class, () -> replayAdmissionService.admit(occurrenceId));

        Assertions.assertThat(replayAdmissionException.getReason()).isEqualTo(expectedReason);
        Mockito.verifyNoInteractions(replayCommandRepository);
    }
}
