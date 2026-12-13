package gregor.avro;

import gregor.config.OfflineKafkaTest;
import gregor.dto.StoredWebhookEnvelope;
import gregor.exception.InvalidWebhookEnvelopeException;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.avro.Schema;
import org.apache.avro.util.ClassSecurityValidator;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class AvroContractsTests {

    private static final int UNKNOWN_WRITER_SCHEMA_ID = 0x01020305;
    private static final String DATUM_MARKER = "PrivateDatumMarker";

    @Autowired
    private ConfluentAvroValueReader confluentAvroValueReader;
    @MockitoBean
    private RestService schemaRegistryRestService;

    @Test
    void rejectsClassesOutsideTheAllowlist() {
        for (Class<?> trustedClass : List.of(WebhookEvent.class, DeliveryAttempt.class, DeliveryOutcome.class, DeliveryFailureDetails.class, DeliveryFailureType.class)) {
            Assertions.assertThatCode(() -> ClassSecurityValidator.validate(trustedClass)).doesNotThrowAnyException();
        }
        Assertions.assertThatThrownBy(() -> ClassSecurityValidator.validate(AvroContractsTests.class)).isInstanceOf(SecurityException.class);
    }

    @Test
    void excludesSensitiveFieldsFromTheWireSchemas() {
        Assertions.assertThat(WebhookEvent.getClassSchema().getFields())
                .extracting(Schema.Field::name)
                .containsExactly("eventId", "eventType", "tenantId", "endpointId", "createdAt", "payload", "retryCount", "nextEligibleAt", "deliveryAttemptCount", "replayCount", "generationStartAttemptCount", "replayCommandId");
        Assertions.assertThat(DeliveryAttempt.getClassSchema().getFields())
                .extracting(Schema.Field::name)
                .containsExactly(
                        "attemptId",
                        "eventId",
                        "tenantId",
                        "endpointId",
                        "eventType",
                        "attemptNumber",
                        "outcome",
                        "httpStatus",
                        "latencyMs",
                        "attemptedAt",
                        "details",
                        "retryCount",
                        "replayCount",
                        "deadLettered",
                        "generationStartAttemptCount"
                );
    }

    @Test
    void declaresNullableTypedDetailsWithoutAWireMessage() {
        Schema.Field detailsField = DeliveryAttempt.getClassSchema().getField("details");
        Assertions.assertThat(detailsField.hasDefaultValue()).isTrue();
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(WebhookEnvelopeFixtures.ENDPOINT_ID, WebhookEnvelopeFixtures.EVENT_ID, 2, null);
        Assertions.assertThat(DeliveryAttempt.newBuilder(deliveryAttempt).clearDetails().build().getDetails()).isNull();
        Assertions.assertThat(detailsField.schema().getTypes()).containsExactly(Schema.create(Schema.Type.NULL), DeliveryFailureDetails.getClassSchema());
        Schema detailsSchema = DeliveryFailureDetails.getClassSchema();
        Assertions.assertThat(detailsSchema.getFields()).extracting(Schema.Field::name).containsExactly("type", "exceptionClass");
        Assertions.assertThat(detailsSchema.getField("type").schema()).isEqualTo(DeliveryFailureType.getClassSchema());
        Assertions.assertThat(DeliveryFailureType.getClassSchema().getEnumSymbols()).containsExactly("HTTP_FAILURE", "TIMEOUT", "INVALID_RESPONSE", "CONNECTION_FAILURE");
        Schema.Field exceptionClassField = detailsSchema.getField("exceptionClass");
        Assertions.assertThat(exceptionClassField.hasDefaultValue()).isTrue();
        Assertions.assertThat(exceptionClassField.schema().getTypes()).extracting(Schema::getType).containsExactly(Schema.Type.NULL, Schema.Type.STRING);
        Assertions.assertThat(DeliveryFailureDetails.newBuilder().setType(DeliveryFailureType.TIMEOUT).build().getExceptionClass()).isNull();
    }

    @NullSource
    @ParameterizedTest
    @EnumSource(DeliveryFailureType.class)
    void readsCurrentFramedAttempts(DeliveryFailureType deliveryFailureType) throws Exception {
        this.registeredSchema(24, DeliveryAttempt.getClassSchema());
        String exceptionClass = Objects.equals(deliveryFailureType, DeliveryFailureType.HTTP_FAILURE) ? null : "X".repeat(128);
        DeliveryFailureDetails deliveryFailureDetails = Objects.isNull(deliveryFailureType) ? null : new DeliveryFailureDetails(deliveryFailureType, exceptionClass);
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(WebhookEnvelopeFixtures.ENDPOINT_ID, WebhookEnvelopeFixtures.EVENT_ID, 2, deliveryFailureDetails);
        byte[] valueBytes = WebhookEnvelopeFixtures.frame(24, WebhookEnvelopeFixtures.writeDatum(deliveryAttempt));

        Assertions.assertThat(this.confluentAvroValueReader.readDeliveryAttempt(valueBytes)).isEqualTo(deliveryAttempt);
    }

    @Test
    void readsNoncanonicalDeadLetterBooleanAsFalse() throws Exception {
        this.registeredSchema(25, DeliveryAttempt.getClassSchema());
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(WebhookEnvelopeFixtures.ENDPOINT_ID, WebhookEnvelopeFixtures.EVENT_ID, 2, null);
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(deliveryAttempt);
        // Only the single-byte generation start follows deadLettered.
        datumBytes[datumBytes.length - 2] = 2;
        Assertions.assertThat(this.confluentAvroValueReader.readDeliveryAttempt(WebhookEnvelopeFixtures.frame(25, datumBytes)).getDeadLettered()).isFalse();
    }

    @Test
    void defaultsTheCurrentWireRecordsToNoReplayCommandAndZeroGenerationStart() {
        for (Schema schema : List.of(WebhookEvent.getClassSchema(), DeliveryAttempt.getClassSchema())) {
            Schema.Field generationStart = schema.getField("generationStartAttemptCount");
            Assertions.assertThat(generationStart.schema().getType()).isEqualTo(Schema.Type.INT);
            Assertions.assertThat(generationStart.defaultVal()).isEqualTo(0);
        }
        Schema.Field replayCommandId = WebhookEvent.getClassSchema().getField("replayCommandId");
        Assertions.assertThat(replayCommandId.hasDefaultValue()).isTrue();
        Assertions.assertThat(replayCommandId.schema().getTypes()).extracting(Schema::getType).containsExactly(Schema.Type.NULL, Schema.Type.STRING);
        Assertions.assertThat(WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 0, null).getReplayCommandId()).isNull();
    }

    @Test
    void rejectsAnIncompatibleDeliveryAttemptWriterSchema() throws Exception {
        this.registeredSchema(19, Schema.create(Schema.Type.STRING));
        byte[] valueBytes = HexFormat.of().parseHex("00000000130241");

        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class).isThrownBy(() -> this.confluentAvroValueReader.readDeliveryAttempt(valueBytes)).withMessage("Delivery attempt writer schema is incompatible").withNoCause();
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 1})
    void rejectsTruncatedAndTrailingAttemptBytes(int lengthDelta) throws Exception {
        this.registeredSchema(20, DeliveryAttempt.getClassSchema());
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt("00000000-0000-0000-0000-000000000020", WebhookEnvelopeFixtures.EVENT_ID, 2, null);
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(deliveryAttempt);
        byte[] valueBytes = WebhookEnvelopeFixtures.frame(20, Arrays.copyOf(datumBytes, datumBytes.length + lengthDelta));

        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class).isThrownBy(() -> this.confluentAvroValueReader.readDeliveryAttempt(valueBytes)).withMessage("Delivery attempt datum is malformed").withNoCause();
    }

    @Test
    void rejectsUnknownWebhookSchemaId() throws Exception {
        WebhookEvent webhookEvent = WebhookEvent
                .newBuilder(WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT))
                .setPayload(ByteBuffer.wrap(DATUM_MARKER.getBytes(StandardCharsets.UTF_8)))
                .build();
        byte[] valueBytes = WebhookEnvelopeFixtures.frame(UNKNOWN_WRITER_SCHEMA_ID, WebhookEnvelopeFixtures.writeDatum(webhookEvent));

        this.assertUnknownSchemaId(() -> this.confluentAvroValueReader.readWebhookEvent(valueBytes));
    }

    @Test
    void rejectsUnknownDeliveryAttemptSchemaId() throws Exception {
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt("00000000-0000-0000-0000-000000000021", WebhookEnvelopeFixtures.EVENT_ID, 2, new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, DATUM_MARKER));
        byte[] valueBytes = WebhookEnvelopeFixtures.frame(UNKNOWN_WRITER_SCHEMA_ID, WebhookEnvelopeFixtures.writeDatum(deliveryAttempt));

        this.assertUnknownSchemaId(() -> this.confluentAvroValueReader.readDeliveryAttempt(valueBytes));
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "00", "0000000011", "010000001101", "000000000001", "008000000001", "00ffffffff01"})
    void rejectsMalformedFramesWithoutResolvingSchemas(String hex) {
        byte[] valueBytes = Objects.isNull(hex) ? null : HexFormat.of().parseHex(hex);
        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class).isThrownBy(() -> this.confluentAvroValueReader.readWebhookEvent(valueBytes)).withMessage("Confluent Avro value framing is malformed").withNoCause();
        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class).isThrownBy(() -> this.confluentAvroValueReader.readDeliveryAttempt(valueBytes)).withMessage("Confluent Avro value framing is malformed").withNoCause();
        Mockito.verifyNoInteractions(this.schemaRegistryRestService);
    }

    @Test
    void stripsOnlyTheFiveBytePrefixAndUsesABigEndianSchemaId() {
        byte[] valueBytes = HexFormat.of().parseHex("000102030400ff7b");
        StoredWebhookEnvelope storedWebhookEnvelope = this.confluentAvroValueReader.unframe(valueBytes);
        Arrays.fill(valueBytes, (byte) 0);

        Assertions.assertThat(storedWebhookEnvelope.writerSchemaId()).isEqualTo(16_909_060);
        Assertions.assertThat(storedWebhookEnvelope.datumBytes()).containsExactly(0x00, 0xff, 0x7b);
        Mockito.verifyNoInteractions(this.schemaRegistryRestService);
    }

    private void assertUnknownSchemaId(ThrowingCallable throwingCallable) throws Exception {
        String lookupMarker = "private-registry-detail";
        Mockito.when(this.schemaRegistryRestService.getId(UNKNOWN_WRITER_SCHEMA_ID)).thenThrow(new RestClientException(lookupMarker, 404, 40403));

        Assertions.assertThatThrownBy(throwingCallable)
                .isExactlyInstanceOf(InvalidWebhookEnvelopeException.class)
                .hasMessage("Avro writer schema could not be resolved")
                .hasNoCause()
                .satisfies(throwable -> Assertions.assertThat(ExceptionUtils.getStackTrace(throwable)).doesNotContain(DATUM_MARKER, lookupMarker));
        Mockito.verify(this.schemaRegistryRestService).getId(UNKNOWN_WRITER_SCHEMA_ID);
        Mockito.verifyNoMoreInteractions(this.schemaRegistryRestService);
    }

    private void registeredSchema(int writerSchemaId, Schema writerSchema) throws Exception {
        SchemaString schemaString = new SchemaString();
        schemaString.setSchemaString(writerSchema.toString());
        schemaString.setSchemaType("AVRO");
        schemaString.setReferences(List.of());
        Mockito.when(this.schemaRegistryRestService.getId(writerSchemaId)).thenReturn(schemaString);
    }
}
