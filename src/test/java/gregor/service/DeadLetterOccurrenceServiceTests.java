package gregor.service;

import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.config.OfflineKafkaTest;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = "gregor.kafka.topics.dead-letter-retention=30d")
class DeadLetterOccurrenceServiceTests {

    private static final UUID EVENT_ID = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
    private static final UUID OCCURRENCE_ID = UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff");
    private static final Instant DEAD_LETTERED_AT = Instant.parse("2026-01-01T12:00:00.123Z");

    @Autowired
    private DeadLetterOccurrenceService deadLetterOccurrenceService;
    @MockitoBean
    private ConfluentAvroValueReader confluentAvroValueReader;
    @MockitoBean
    private WebhookEnvelopeCodec webhookEnvelopeCodec;
    @MockitoBean
    private DeadLetterOccurrenceIds deadLetterOccurrenceIds;
    @MockitoBean
    private DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;
    @MockitoSpyBean
    private Clock clock;

    private final StoredWebhookEnvelope storedWebhookEnvelope = new StoredWebhookEnvelope(17, new byte[]{(byte) 0xff, 1});
    private final byte[] valueBytes = {0, 0, 0, 0, 17, (byte) 0xff, 1};

    @BeforeEach
    void supplyFramedFixture() {
        Mockito.doReturn(DEAD_LETTERED_AT).when(this.clock).instant();
        Mockito.when(this.confluentAvroValueReader.unframeWebhookEvent(this.valueBytes)).thenReturn(this.storedWebhookEnvelope);
        Mockito.when(this.deadLetterOccurrenceIds.create(EVENT_ID)).thenReturn(OCCURRENCE_ID);
    }

    @ParameterizedTest
    @CsvSource({
            "4, true, 452",
            "60, true, 453",
            "-1, false, 452"
    })
    void keepsTheOriginalEnvelopeAndRecordsCounterValidityAndReplaySize(int deliveryAttemptCount, boolean replayCountersValid, int replayDatumSize) {
        WebhookEvent webhookEvent = WebhookEvent.newBuilder(WebhookEnvelopeFixtures.currentEvent("00112233-4455-6677-8899-AABBCCDDEEFF", 2, Instant.EPOCH)).setDeliveryAttemptCount(deliveryAttemptCount).build();
        Mockito.when(this.webhookEnvelopeCodec.decode(this.storedWebhookEnvelope)).thenReturn(webhookEvent);

        this.deadLetterOccurrenceService.persistKafkaRecord(this.valueBytes, DEAD_LETTERED_AT.toEpochMilli());

        DeliveryKey deliveryKey = new DeliveryKey(UUID.fromString(WebhookEnvelopeFixtures.TENANT_ID), EVENT_ID, UUID.fromString(WebhookEnvelopeFixtures.ENDPOINT_ID));
        Mockito.verify(this.deadLetterOccurrenceRepository).insertIfAbsent(new DeadLetterOccurrence(
                OCCURRENCE_ID,
                deliveryKey,
                2,
                this.storedWebhookEnvelope,
                deliveryAttemptCount,
                replayDatumSize,
                replayCountersValid,
                DEAD_LETTERED_AT,
                Instant.parse("2026-01-31T12:00:00.123Z")
        ));
    }

    @ParameterizedTest
    @CsvSource({"tenantId, Webhook envelope tenant ID must be a UUID", "endpointId, Webhook envelope endpoint ID must be a UUID"})
    void rejectsInvalidDeliveryIdentityWithoutWritingTheEnvelope(String fieldName, String expectedMessage) {
        WebhookEvent webhookEvent = WebhookEnvelopeFixtures.currentEvent(EVENT_ID.toString(), 1, null);
        webhookEvent.put(WebhookEvent.getClassSchema().getField(fieldName).pos(), "1-2-3-4-5");
        Mockito.when(this.webhookEnvelopeCodec.decode(this.storedWebhookEnvelope)).thenReturn(webhookEvent);

        this.assertRejected(DEAD_LETTERED_AT.toEpochMilli(), expectedMessage);
    }

    @ParameterizedTest
    @CsvSource({
            "private-payload-marker, 0, Webhook envelope event ID must be a UUID",
            "1-2-3-4-5, 0, Webhook envelope event ID must be a UUID",
            "00112233-4455-6677-8899-aabbccddeeff, -1, Dead-letter replay count must be nonnegative"
    })
    void rejectsInvalidEnvelopeIdentityEvenWhenExpired(String eventId, int replayCount, String message) {
        Mockito.when(this.webhookEnvelopeCodec.decode(this.storedWebhookEnvelope)).thenReturn(WebhookEnvelopeFixtures.currentEvent(eventId, replayCount, null));

        this.assertRejected(0L, message);
    }

    @ParameterizedTest
    @MethodSource("badTimestamps")
    void rejectsMissingNegativeAndNonLongKafkaTimestamps(Object timestamp) {
        Mockito.when(this.webhookEnvelopeCodec.decode(this.storedWebhookEnvelope)).thenReturn(WebhookEnvelopeFixtures.currentEvent(EVENT_ID.toString(), 2, null));

        this.assertRejected(timestamp, "Dead-letter Kafka record timestamp must be nonnegative epoch milliseconds");
    }

    @ParameterizedTest
    @MethodSource("badOccurrenceIds")
    void rejectsInvalidGeneratedIdentityBeforeExpiryDecision(UUID occurrenceId, String message) {
        Mockito.when(this.webhookEnvelopeCodec.decode(this.storedWebhookEnvelope)).thenReturn(WebhookEnvelopeFixtures.currentEvent(EVENT_ID.toString(), 2, null));
        Mockito.when(this.deadLetterOccurrenceIds.create(EVENT_ID)).thenReturn(occurrenceId);

        this.assertRejected(0L, message);
    }

    private void assertRejected(Object timestamp, String message) {
        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> this.deadLetterOccurrenceService.persistKafkaRecord(this.valueBytes, timestamp)).withMessage(message).withNoCause();
        Mockito.verifyNoInteractions(this.deadLetterOccurrenceRepository);
    }

    private static Stream<Arguments> badTimestamps() {
        return Stream.of(Arguments.of((Object) null), Arguments.of(-1L), Arguments.of(1234), Arguments.of("1234"), Arguments.of(Instant.EPOCH));
    }

    private static Stream<Arguments> badOccurrenceIds() {
        return Stream.of(
                Arguments.of(null, "Dead-letter occurrence ID is required"),
                Arguments.of(EVENT_ID, "Dead-letter occurrence ID must differ from the event ID"),
                Arguments.of(UUID.fromString("00000000-4455-4677-8899-aabbccddeeff"), "Dead-letter occurrence ID has the wrong bucket")
        );
    }
}
