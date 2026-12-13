package gregor.avro;

import gregor.dto.StoredWebhookEnvelope;
import gregor.exception.InvalidWebhookEnvelopeException;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParser;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.Decoder;
import org.apache.avro.specific.SpecificDatumReader;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

@ExtendWith(AvroClassSecurityExtension.class)
class WebhookEnvelopeCodecTests {

    private static final String MALFORMED_DATUM = "Webhook envelope datum is malformed";
    private static final String INCOMPATIBLE_SCHEMA = "Webhook envelope writer schema is incompatible";

    private final AvroDatumDecoder avroDatumDecoder = new AvroDatumDecoder();

    @ParameterizedTest
    @ValueSource(ints = {Integer.MIN_VALUE, -1, 0})
    void rejectsNonpositiveWriterId(int writerSchemaId) {
        assertFailure(() -> StoredWebhookEnvelope.fromBuffer(writerSchemaId, null), "Webhook envelope writer schema ID must be positive");
        assertFailure(() -> new StoredWebhookEnvelope(writerSchemaId, new byte[]{1}), "Webhook envelope writer schema ID must be positive");
    }

    @Test
    void rejectsMissingDatum() {
        assertFailure(() -> StoredWebhookEnvelope.fromBuffer(17, null), MALFORMED_DATUM);
        assertFailure(() -> StoredWebhookEnvelope.fromBuffer(17, ByteBuffer.allocate(1).position(1)), MALFORMED_DATUM);
        assertFailure(() -> new StoredWebhookEnvelope(17, null), MALFORMED_DATUM);
        assertFailure(() -> new StoredWebhookEnvelope(17, new byte[0]), MALFORMED_DATUM);
    }

    @Test
    void snapshotsOnlyRemainingBytesAndReturnsIndependentReadOnlyViews() {
        ByteBuffer byteBuffer = ByteBuffer.wrap(new byte[]{9, 1, 2, 8}, 1, 2);
        StoredWebhookEnvelope storedWebhookEnvelope = StoredWebhookEnvelope.fromBuffer(17, byteBuffer);
        Assertions.assertThat(byteBuffer.position()).isOne();
        Assertions.assertThat(byteBuffer.limit()).isEqualTo(3);
        byteBuffer.put(1, (byte) 0);
        ByteBuffer datumByteBuffer = storedWebhookEnvelope.datumBuffer();
        Assertions.assertThat(datumByteBuffer.isReadOnly()).isTrue();
        Assertions.assertThat(datumByteBuffer.get()).isEqualTo((byte) 1);
        Assertions.assertThat(storedWebhookEnvelope.datumBuffer()).isEqualTo(ByteBuffer.wrap(new byte[]{1, 2}));
        Assertions.assertThat(storedWebhookEnvelope).isEqualTo(new StoredWebhookEnvelope(17, new byte[]{1, 2}));
    }

    @Test
    void storedEnvelopeDefensivelyCopiesDatumAndRedactsItsStringForm() {
        byte[] datumBytes = {0x7b, 0x20, 0x7d};
        StoredWebhookEnvelope storedWebhookEnvelope = new StoredWebhookEnvelope(17, datumBytes);
        datumBytes[0] = 0;
        storedWebhookEnvelope.datumBytes()[1] = 0;
        Assertions.assertThat(storedWebhookEnvelope.datumBytes()).containsExactly(0x7b, 0x20, 0x7d);
        Assertions.assertThat(storedWebhookEnvelope.toString()).isEqualTo("StoredWebhookEnvelope[redacted]");
    }

    @Test
    void storedEnvelopeCopiesHaveEqualValuesAndHashCodes() {
        StoredWebhookEnvelope storedWebhookEnvelope = new StoredWebhookEnvelope(17, new byte[]{1, 2, 3});
        StoredWebhookEnvelope copiedStoredWebhookEnvelope = new StoredWebhookEnvelope(storedWebhookEnvelope.writerSchemaId(), storedWebhookEnvelope.datumBytes());

        Assertions.assertThat(copiedStoredWebhookEnvelope).isEqualTo(storedWebhookEnvelope).hasSameHashCodeAs(storedWebhookEnvelope);
        Assertions.assertThat(storedWebhookEnvelope).isNotEqualTo(new StoredWebhookEnvelope(17, new byte[]{1, 2, 4})).isNotEqualTo(new StoredWebhookEnvelope(18, new byte[]{1, 2, 3}));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ffc08000"})
    void decodesOpaquePayloadBytesWithoutTextValidation(String payloadHex) throws IOException {
        byte[] payloadBytes = HexFormat.of().parseHex(payloadHex);
        WebhookEvent inputWebhookEvent = WebhookEvent.newBuilder(WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT)).setPayload(ByteBuffer.wrap(payloadBytes)).build();

        WebhookEvent webhookEvent = this.decode(WebhookEvent.getClassSchema(), WebhookEnvelopeFixtures.writeDatum(inputWebhookEvent));

        WebhookEnvelopeFixtures.assertIdentityAndPayload(webhookEvent, WebhookEnvelopeFixtures.EVENT_ID, payloadBytes);
    }

    @ParameterizedTest
    @ValueSource(strings = {"{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}", "[{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},\"null\"]"})
    void resolvesCompatibleEligibilityTypesAgainstTheCurrentReaderUnion(String eligibilityTypeJson) throws IOException {
        Schema writerSchema = withReplacedField("nextEligibleAt", "nextEligibleAt", SchemaParser.parseSingle(eligibilityTypeJson));
        GenericRecord genericRecord = WebhookEnvelopeFixtures.genericEvent(writerSchema, WebhookEnvelopeFixtures.EVENT_ID, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT);

        this.assertDecodesCurrentEvent(writerSchema, WebhookEnvelopeFixtures.writeDatum(genericRecord));
    }

    @Test
    void decodesAlternateArrayBlocksAndDoesNotInterpretOpaqueBytesAsText() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"writerItems","type":{"type":"array","items":"int"}}
                """
        );
        byte[] payloadBytes = HexFormat.of().parseHex("ffc08000");
        WebhookEvent webhookEvent = WebhookEvent.newBuilder(WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT)).setPayload(ByteBuffer.wrap(payloadBytes)).build();
        // A sized block of two ints, an unsized block of one int, then the terminator.
        byte[] datumBytes = WebhookEnvelopeFixtures.appendBytes(WebhookEnvelopeFixtures.writeDatum(webhookEvent), HexFormat.of().parseHex("03040204020600"));
        WebhookEnvelopeFixtures.assertIdentityAndPayload(this.decode(writerSchema, datumBytes), WebhookEnvelopeFixtures.EVENT_ID, payloadBytes);
    }

    @Test
    void skipsNoncanonicalBooleanAndInvalidUtf8WriterFields() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"flag","type":"boolean"},{"name":"note","type":"string"}
                """
        );
        this.assertDecodesCurrentEvent(writerSchema, WebhookEnvelopeFixtures.currentDatumWith(HexFormat.of().parseHex("0204c080")));
    }

    @Test
    void skipsFiniteRecursiveAndZeroWidthWriterFields() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"emptyItems","type":{"type":"array","items":"null"}},
                {"name":"link","type":{"type":"record","name":"Link","fields":[{"name":"next","type":["null","Link"]}]}}
                """
        );
        // Two null items and an array terminator, then one nested link ending in null.
        this.assertDecodesCurrentEvent(writerSchema, WebhookEnvelopeFixtures.currentDatumWith(HexFormat.of().parseHex("04000200")));
    }

    @Test
    void decodesSizedMapBlockWithUtf8KeyAndOpaqueFixedValue() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"writerMap","type":{"type":"map","values":{"type":"fixed","name":"OpaquePair","size":2}}}
                """
        );
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith(HexFormat.of().parseHex("010e08f09f9a80ff8000"));
        this.assertDecodesCurrentEvent(writerSchema, datumBytes);
    }

    @Test
    void decodesNestedSizedBlocksAndContinuesIntoFollowingBlocks() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"writerMap","type":{"type":"map","values":{"type":"array","items":"int"}}}
                """
        );
        // A sized map block for a=[1,2] with two array blocks, then an unsized block for b=[].
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith(HexFormat.of().parseHex("011002610102020204000202620000"));
        this.assertDecodesCurrentEvent(writerSchema, datumBytes);
    }

    @ParameterizedTest
    @MethodSource("incompatibleSchemas")
    void rejectsIncompatibleWriterSchemaEvenWhenAvroAllowsPromotion(Schema writerSchema) {
        assertFailure(() -> this.decode(writerSchema, new byte[]{1}), INCOMPATIBLE_SCHEMA);
    }

    @Test
    void sanitizesCompatibilityFailuresForBothRecordDescriptions() {
        for (Throwable failure : List.of(new IllegalStateException("private schema"), new StackOverflowError("private schema"))) {
            Schema writerSchema = Mockito.mock(Schema.class);
            Mockito.when(writerSchema.getType()).thenThrow(failure);
            assertFailure(() -> this.decode(writerSchema, new byte[]{1}), "Webhook envelope writer schema is invalid");
            assertFailure(() -> this.avroDatumDecoder.decodeDatum(writerSchema, new byte[]{1}, DeliveryAttempt.class, DeliveryAttempt.getClassSchema(), "Delivery attempt"), "Delivery attempt writer schema is invalid");
        }
    }

    @Test
    void sanitizesReaderFailuresAndNullResultsForBothRecordDescriptions() throws IOException {
        byte[] webhookBytes = WebhookEnvelopeFixtures.currentDatumWith();
        byte[] attemptBytes = WebhookEnvelopeFixtures.writeDatum(DeliveryAttemptFixtures.attempt(WebhookEnvelopeFixtures.ENDPOINT_ID, WebhookEnvelopeFixtures.EVENT_ID, 2, null));
        Schema attemptSchema = DeliveryAttempt.getClassSchema();
        for (Throwable failure : Arrays.asList(new IOException("private datum"), new IllegalStateException("private schema"), new StackOverflowError("private datum"), null)) {
            try (
                    MockedConstruction<?> _ = Mockito.mockConstruction(
                            SpecificDatumReader.class,
                            (specificDatumReader, _) -> {
                                if (Objects.nonNull(failure)) {
                                    Mockito.doThrow(failure).<SpecificDatumReader<?>>when(specificDatumReader).read(Mockito.isNull(), Mockito.any(Decoder.class));
                                }
                            }
                    )
            ) {
                // For a null result, leave no unread bytes that could independently cause rejection.
                this.assertMalformed(WebhookEvent.getClassSchema(), Objects.isNull(failure) ? new byte[0] : webhookBytes);
                byte[] datumBytes = Objects.isNull(failure) ? new byte[0] : attemptBytes;
                assertFailure(() -> this.avroDatumDecoder.decodeDatum(attemptSchema, datumBytes, DeliveryAttempt.class, attemptSchema, "Delivery attempt"), "Delivery attempt datum is malformed");
            }
        }
    }

    @Test
    void rejectsTopLevelNumericPromotions() {
        Schema attemptSchema = DeliveryAttempt.getClassSchema();
        Schema intWriterSchema = replaceType(attemptSchema, "latencyMs", Schema.create(Schema.Type.INT));
        Schema doubleReaderSchema = replaceType(attemptSchema, "latencyMs", Schema.create(Schema.Type.DOUBLE));
        assertFailure(() -> this.avroDatumDecoder.decodeDatum(intWriterSchema, new byte[]{1}, DeliveryAttempt.class, attemptSchema, "Delivery attempt"), "Delivery attempt writer schema is incompatible");
        assertFailure(() -> this.avroDatumDecoder.decodeDatum(attemptSchema, new byte[]{1}, DeliveryAttempt.class, doubleReaderSchema, "Delivery attempt"), "Delivery attempt writer schema is incompatible");
    }

    @Test
    void allowsStandardBytesToStringPromotionInsideDetails() throws IOException {
        Schema detailsSchema = replaceType(DeliveryFailureDetails.getClassSchema(), "exceptionClass", Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.BYTES)));
        Schema attemptSchema = DeliveryAttempt.getClassSchema();
        Schema writerSchema = replaceType(attemptSchema, "details", Schema.createUnion(Schema.create(Schema.Type.NULL), detailsSchema));
        DeliveryFailureDetails deliveryFailureDetails = new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, "HttpTimeoutException");
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(WebhookEnvelopeFixtures.ENDPOINT_ID, WebhookEnvelopeFixtures.EVENT_ID, 2, deliveryFailureDetails);
        // Avro bytes and UTF-8 strings use the same length-prefixed encoding.
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(deliveryAttempt);
        Assertions.assertThat(this.avroDatumDecoder.decodeDatum(writerSchema, datumBytes, DeliveryAttempt.class, attemptSchema, "Delivery attempt")).isEqualTo(deliveryAttempt);
    }

    private static Schema replaceType(Schema recordSchema, String fieldName, Schema fieldSchema) {
        List<Schema.Field> fields = recordSchema.getFields().stream().map(field -> new Schema.Field(field, Objects.equals(field.name(), fieldName) ? fieldSchema : field.schema())).toList();
        return Schema.createRecord(recordSchema.getName(), null, recordSchema.getNamespace(), false, fields);
    }

    private static Stream<Schema> incompatibleSchemas() {
        String currentSchemaJson = WebhookEvent.getClassSchema().toString();
        return Stream.of(
                Schema.create(Schema.Type.STRING),
                SchemaParser.parseSingle(currentSchemaJson.replace("gregor.avro", "different.avro")),
                SchemaParser.parseSingle(currentSchemaJson.replace("timestamp-millis", "timestamp-micros")),
                withReplacedField("endpointId", "endpointId", Schema.create(Schema.Type.BYTES)),
                withReplacedField("endpointId", "endpointId", SchemaParser.parseSingle("[\"string\",\"bytes\"]")),
                withReplacedField("createdAt", "createdAt", Schema.create(Schema.Type.LONG)),
                withReplacedField("payload", "payload", Schema.create(Schema.Type.STRING)),
                withReplacedField("endpointId", "otherId", Schema.create(Schema.Type.STRING)),
                withReplacedField("nextEligibleAt", "nextEligibleAt", SchemaParser.parseSingle("[\"null\",\"long\"]"))
        );
    }

    private static Schema withReplacedField(String fieldName, String replacementName, Schema fieldSchema) {
        Schema currentSchema = WebhookEvent.getClassSchema();
        List<Schema.Field> fields = currentSchema.getFields().stream().map(field -> Objects.equals(field.name(), fieldName) ? new Schema.Field(replacementName, fieldSchema) : new Schema.Field(field, field.schema())).toList();
        return Schema.createRecord(currentSchema.getName(), null, currentSchema.getNamespace(), false, fields);
    }

    @Test
    void rejectsInvalidUnionIndexTruncationAndTrailingBytes() throws IOException {
        Schema writerSchema = WebhookEvent.getClassSchema();
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith();
        this.assertMalformed(writerSchema, Arrays.copyOf(datumBytes, datumBytes.length - 1));
        this.assertMalformed(writerSchema, WebhookEnvelopeFixtures.appendBytes(datumBytes, new byte[]{0}));
        datumBytes[datumBytes.length - 1] = 4; // replayCommandId has only branches 0 and 1.
        this.assertMalformed(writerSchema, datumBytes);
    }

    @Test
    void replacesMalformedSharedUtf8() throws IOException {
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith();
        // The datum starts with the single-byte Avro length of a 36-byte UUID string.
        datumBytes[1] = (byte) 0xff;
        Assertions.assertThat(this.decode(WebhookEvent.getClassSchema(), datumBytes).getEventId()).isEqualTo("\ufffd" + WebhookEnvelopeFixtures.EVENT_ID.substring(1));
    }

    private void assertDecodesCurrentEvent(Schema writerSchema, byte[] datumBytes) {
        WebhookEvent expectedWebhookEvent = WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT);
        Assertions.assertThat(this.decode(writerSchema, datumBytes)).isEqualTo(expectedWebhookEvent);
    }

    private void assertMalformed(Schema writerSchema, byte[] datumBytes) {
        assertFailure(() -> this.decode(writerSchema, datumBytes), MALFORMED_DATUM);
    }

    private WebhookEvent decode(Schema writerSchema, byte[] datumBytes) {
        return this.avroDatumDecoder.decodeDatum(writerSchema, datumBytes, WebhookEvent.class, WebhookEvent.getClassSchema(), "Webhook envelope");
    }

    private static void assertFailure(ThrowingCallable throwingCallable, String message) {
        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class)
                .isThrownBy(throwingCallable)
                .isInstanceOf(IllegalArgumentException.class)
                .withMessage(message)
                .withNoCause()
                .satisfies(exception -> Assertions.assertThat(exception.getSuppressed()).isEmpty());
    }
}
