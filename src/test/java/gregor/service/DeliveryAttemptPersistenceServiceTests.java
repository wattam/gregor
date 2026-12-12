package gregor.service;

import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.config.OfflineKafkaTest;
import gregor.dto.DeliveryOutcome;
import gregor.entity.DeliveryAttemptKey;
import gregor.repository.DeliveryAttemptRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class DeliveryAttemptPersistenceServiceTests {

    private static final UUID ATTEMPT_ID = UUID.fromString("00000000-0000-0000-0000-000000000020");
    private static final UUID EVENT_ID = UUID.fromString("00000000-0000-0000-0000-000000000010");

    @Autowired
    private DeliveryAttemptPersistenceService deliveryAttemptPersistenceService;
    @MockitoBean
    private DeliveryAttemptRepository deliveryAttemptRepository;

    @Test
    void passesTypedAuditFieldsIncludingNullStatusAndAReadOnlyDetailsCopy() {
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, "{\"type\":\"TIMEOUT\",\"exceptionClass\":\"HttpTimeoutException\",\"message\":\"Webhook request timed out.\"}");
        ByteBuffer detailsByteBuffer = ByteBuffer.allocateDirect(deliveryAttempt.getDetails().remaining() + 2).put((byte) 0xff).put(deliveryAttempt.getDetails()).put((byte) 0xff);
        int limit = detailsByteBuffer.capacity() - 1;
        detailsByteBuffer.position(1).limit(limit);
        deliveryAttempt.put(DeliveryAttempt.getClassSchema().getField("details").pos(), detailsByteBuffer.asReadOnlyBuffer());
        this.deliveryAttemptPersistenceService.persist(deliveryAttempt);

        ArgumentCaptor<gregor.entity.DeliveryAttempt> deliveryAttemptCaptor = ArgumentCaptor.forClass(gregor.entity.DeliveryAttempt.class);
        Mockito.verify(this.deliveryAttemptRepository).insertIfAbsent(deliveryAttemptCaptor.capture());
        this.assertAudit(deliveryAttemptCaptor.getValue());
        Assertions.assertThat(deliveryAttempt.getDetails().position()).isOne();
        Assertions.assertThat(deliveryAttempt.getDetails().limit()).isEqualTo(limit);
    }

    @ParameterizedTest
    @ValueSource(strings = {"attemptId", "eventId", "tenantId", "endpointId"})
    void rejectsInvalidIdsWithoutEchoingTheInputOrWriting(String fieldName) {
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, "{}");
        deliveryAttempt.put(DeliveryAttempt.getClassSchema().getField(fieldName).pos(), "1-2-3-4-5");

        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> this.deliveryAttemptPersistenceService.persist(deliveryAttempt)).withMessage("Delivery attempt IDs must be UUIDs").withNoCause();
        Mockito.verifyNoInteractions(this.deliveryAttemptRepository);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "", "null", "[]", "{", "{} {}", "{\"type\":null}", "{\"type\":1}", "{\"type\":\"other\"}",
            "{\"payload\":\"private-payload\"}", "{\"exceptionClass\":\"java.io.IOException\"}", "{\"exceptionClass\":\"bad-name\"}",
            "{\"type\":\"TIMEOUT\",\"message\":\"private-response-body\"}",
            "{\"type\":\"TIMEOUT\",\"message\":\"Webhook connection failed.\"}", "{\"message\":\"Webhook request timed out.\"}"
    })
    void rejectsNonAuditJsonWithoutWritingOrLeakingInput(String details) {
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, details);

        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> this.deliveryAttemptPersistenceService.persist(deliveryAttempt)).withMessage("Delivery attempt details must contain valid audit JSON").withNoCause();
        Mockito.verifyNoInteractions(this.deliveryAttemptRepository);
    }

    private void assertAudit(gregor.entity.DeliveryAttempt mappedDeliveryAttempt) {
        Assertions.assertThat(mappedDeliveryAttempt).isEqualTo(new gregor.entity.DeliveryAttempt(
                new DeliveryAttemptKey(UUID.fromString("00000000-0000-0000-0000-000000000001"), EVENT_ID, UUID.fromString("00000000-0000-0000-0000-000000000002"), 1, 3),
                ATTEMPT_ID,
                "delivery.test",
                DeliveryOutcome.RETRYABLE_FAILURE,
                null,
                25L,
                Instant.parse("2026-01-01T12:00:00.123Z"),
                Map.of("type", "TIMEOUT", "exceptionClass", "HttpTimeoutException", "message", "Webhook request timed out."),
                2,
                2,
                true
        ));
        Assertions.assertThatThrownBy(() -> mappedDeliveryAttempt.details().put("type", "CONNECTION_FAILURE")).isInstanceOf(UnsupportedOperationException.class);
    }
}
