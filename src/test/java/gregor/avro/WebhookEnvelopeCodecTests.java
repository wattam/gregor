package gregor.avro;

import gregor.dto.StoredWebhookEnvelope;
import gregor.exception.InvalidWebhookEnvelopeException;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParser;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.ClassSecurityValidator;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.context.support.GenericApplicationContext;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

class WebhookEnvelopeCodecTests {

    private static final String MALFORMED_DATUM = "Webhook envelope datum is malformed";
    private static final String INCOMPATIBLE_SCHEMA = "Webhook envelope writer schema is incompatible";

    private static ClassSecurityValidator.ClassSecurityPredicate previousClassSecurityPredicate;

    private final AvroDatumDecoder avroDatumDecoder = new AvroDatumDecoder();

    @BeforeAll
    static void configureAvroClassSecurity() {
        previousClassSecurityPredicate = ClassSecurityValidator.getGlobal();
        try (GenericApplicationContext genericApplicationContext = new GenericApplicationContext()) {
            new AvroClassSecurityInitializer().initialize(genericApplicationContext);
        }
    }

    @AfterAll
    static void restoreAvroClassSecurity() {
        ClassSecurityValidator.setGlobal(previousClassSecurityPredicate);
    }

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

    @ParameterizedTest
    @ValueSource(strings = {"808080801000", "ffffffff0f0000"})
    void projectsLargeZeroWidthWriterArrayInEitherBlockLayout(String blockHex) throws IOException {
        String currentSchemaJson = WebhookEvent.getClassSchema().toString();
        Schema writerSchema = SchemaParser.parseSingle(currentSchemaJson.replace(
                "{\"name\":\"replayCommandId\"",
                """
                {"name":"writerItems","type":{"type":"array","items":"null"}},{"name":"replayCommandId"
                """.stripTrailing()
        ));
        byte[] currentDatumBytes = WebhookEnvelopeFixtures.currentDatumWith();
        // Insert one block of 2^31 nulls before the final single-byte null command ID.
        byte[] blockBytes = HexFormat.of().parseHex(blockHex);
        byte[] datumBytes = Arrays.copyOf(currentDatumBytes, currentDatumBytes.length + blockBytes.length);
        int replayCommandIdOffset = currentDatumBytes.length - 1;
        System.arraycopy(blockBytes, 0, datumBytes, replayCommandIdOffset, blockBytes.length);
        datumBytes[datumBytes.length - 1] = currentDatumBytes[replayCommandIdOffset];

        this.assertDecodesCurrentEvent(writerSchema, datumBytes);
    }

    @Test
    void projectsReusedZeroWidthRecordsWithoutSkippingConsumingFields() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"writerItems","type":{"type":"array","items":{"type":"record","name":"Item","fields":[
                    {"name":"tree","type":%s},{"name":"verified","type":"boolean"}
                ]}}}
                """.formatted(zeroWidthTreeSchemaJson())
        );
        // The two items' trees are empty on the wire. Only the block count, booleans, and terminator are encoded.
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith(HexFormat.of().parseHex("04010000"));

        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> this.assertDecodesCurrentEvent(writerSchema, datumBytes));

        datumBytes[datumBytes.length - 2] = 2;
        this.assertMalformed(writerSchema, datumBytes);
    }

    @Test
    void projectsDeepRecursiveWriterOnlyDataAndChecksEveryField() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"writerChain","type":["null",{"type":"record","name":"Link","fields":[
                    {"name":"next","type":["null","Link"]},{"name":"verified","type":"boolean"}
                ]}]}
                """
        );
        int depth = 50_000;
        byte[] chainBytes = new byte[2 * depth + 1];
        Arrays.fill(chainBytes, 0, depth, (byte) 2); // Select Link until the innermost null.
        Arrays.fill(chainBytes, depth + 1, chainBytes.length, (byte) 1); // One true boolean per Link.
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith(chainBytes);

        this.assertDecodesCurrentEvent(writerSchema, datumBytes);

        chainBytes[depth + 1] = 2; // The innermost Link writes its boolean first, immediately after the null index.
        this.assertMalformed(writerSchema, WebhookEnvelopeFixtures.currentDatumWith(chainBytes));
    }

    @Test
    void rejectsNonterminatingRecordWithoutConsumingDatumBytes() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith(
                """
                {"name":"writerLoop","type":{"type":"record","name":"Loop","fields":[{"name":"next","type":"Loop"}]}}
                """
        );
        this.assertMalformed(writerSchema, WebhookEnvelopeFixtures.currentDatumWith());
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

    private static Stream<Schema> incompatibleSchemas() {
        String currentSchemaJson = WebhookEvent.getClassSchema().toString();
        return Stream.of(
                Schema.create(Schema.Type.STRING),
                SchemaParser.parseSingle(currentSchemaJson.replace("gregor.avro", "different.avro")),
                SchemaParser.parseSingle(currentSchemaJson.replace("timestamp-millis", "timestamp-micros")),
                withReplacedField("endpointId", "endpointId", Schema.create(Schema.Type.BYTES)),
                withReplacedField("endpointId", "endpointId", SchemaParser.parseSingle("[\"string\",\"bytes\"]")),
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

    @ParameterizedTest(name = "rejects {0}")
    @MethodSource("malformedWriterOnlyFields")
    void rejectsMalformedWriterOnlyFields(String description, String writerTypeJson, String fieldHex) throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.currentSchemaWith("{\"name\":\"privateWriterField\",\"type\":" + writerTypeJson + "}");
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith(HexFormat.of().parseHex(fieldHex));
        this.assertMalformed(writerSchema, datumBytes);
    }

    private static Stream<Arguments> malformedWriterOnlyFields() {
        return Stream.of(
                Arguments.of("a nonboolean byte", "\"boolean\"", "02"),
                Arguments.of("an overflowing int", "\"int\"", "8080808010"),
                Arguments.of("an overflowing long", "\"long\"", "80808080808080808002"),
                Arguments.of("a negative bytes length", "\"bytes\"", "01"),
                Arguments.of("a truncated fixed field", "{\"type\":\"fixed\",\"name\":\"TwoBytes\",\"size\":2}", "ff"),
                Arguments.of("an invalid enum index", "{\"type\":\"enum\",\"name\":\"Option\",\"symbols\":[\"ONE\"]}", "02"),
                Arguments.of("an invalid union index", "[\"null\",\"int\"]", "04"),
                Arguments.of("invalid UTF-8 in a string", "\"string\"", "04c080"),
                Arguments.of("invalid UTF-8 in a map key", "{\"type\":\"map\",\"values\":\"null\"}", "0202ff00"),
                Arguments.of("an incorrect map block size", "{\"type\":\"map\",\"values\":\"boolean\"}", "010402610100"),
                Arguments.of("an incorrect array block size", "{\"type\":\"array\",\"items\":\"int\"}", "01040200")
        );
    }

    @Test
    void rejectsMalformedSharedTextTruncationAndTrailingBytes() throws IOException {
        Schema writerSchema = WebhookEvent.getClassSchema();
        byte[] datumBytes = WebhookEnvelopeFixtures.currentDatumWith();
        this.assertMalformed(writerSchema, Arrays.copyOf(datumBytes, datumBytes.length - 1));
        this.assertMalformed(writerSchema, WebhookEnvelopeFixtures.appendBytes(datumBytes, new byte[]{0}));
        // The datum starts with the single-byte Avro length of a 36-byte UUID string.
        datumBytes[1] = (byte) 0xff;
        this.assertMalformed(writerSchema, datumBytes);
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

    private static String zeroWidthTreeSchemaJson() {
        String treeSchemaJson = """
                                {"type":"record","name":"Leaf","fields":[{"name":"empty","type":"null"}]}
                                """;
        // Each level doubles the number of encoded leaf instances without adding any bytes.
        String childType = "Leaf";
        for (int level = 1; level <= 25; level++) {
            String parentType = "Branch" + level;
            treeSchemaJson = """
                             {"type":"record","name":"%s","fields":[{"name":"left","type":%s},{"name":"right","type":"%s"}]}
                             """.formatted(parentType, treeSchemaJson, childType);
            childType = parentType;
        }
        return treeSchemaJson;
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
