package gregor.avro;

import gregor.dto.StoredWebhookEnvelope;
import gregor.exception.InvalidWebhookEnvelopeException;
import org.apache.avro.Schema;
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
    @ValueSource(ints = {
            Integer.MIN_VALUE,
            -1,
            0
    })
    void rejectsNonpositiveWriterId(int writerSchemaId) {
        assertFailure(() -> new StoredWebhookEnvelope(writerSchemaId, new byte[]{1}), "Webhook envelope writer schema ID must be positive");
    }

    @Test
    void rejectsMissingDatum() {
        assertFailure(() -> new StoredWebhookEnvelope(17, null), MALFORMED_DATUM);
        assertFailure(() -> new StoredWebhookEnvelope(17, new byte[0]), MALFORMED_DATUM);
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
    @ValueSource(strings = {
            "",
            "ffc08000"
    })
    void decodesOpaquePayloadBytesWithoutTextValidation(String payloadHex) throws IOException {
        byte[] payloadBytes = HexFormat.of().parseHex(payloadHex);
        Schema writerSchema = WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA;
        GenericRecord genericRecord = WebhookEnvelopeFixtures.phaseOneEvent(writerSchema, WebhookEnvelopeFixtures.EVENT_ID);

        genericRecord.put("payload", ByteBuffer.wrap(payloadBytes));

        WebhookEvent webhookEvent = this.decode(writerSchema, WebhookEnvelopeFixtures.writeDatum(genericRecord));

        WebhookEnvelopeFixtures.assertIdentityAndPayload(webhookEvent, WebhookEnvelopeFixtures.EVENT_ID, payloadBytes);
    }

    @Test
    void decodesActualPhaseOneDatumWithOnlyTheReaderDefaults() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA;
        WebhookEvent webhookEvent = this.decode(writerSchema, WebhookEnvelopeFixtures.phaseOneDatumWith());
        WebhookEnvelopeFixtures.assertPhaseOneEvent(webhookEvent, WebhookEnvelopeFixtures.EVENT_ID);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}",
            "[{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"},\"null\"]"
    })
    void resolvesCompatibleEligibilityTypesAgainstTheCurrentReaderUnion(String eligibilityTypeJson) throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith("{\"name\":\"nextEligibleAt\",\"type\":" + eligibilityTypeJson + "}");
        GenericRecord genericRecord = WebhookEnvelopeFixtures.phaseOneEvent(writerSchema, WebhookEnvelopeFixtures.EVENT_ID);
        genericRecord.put("nextEligibleAt", WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT.toEpochMilli());
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(genericRecord);

        WebhookEvent webhookEvent = this.decode(writerSchema, datumBytes);

        WebhookEnvelopeFixtures.assertIdentityAndPayload(webhookEvent, WebhookEnvelopeFixtures.EVENT_ID, new byte[]{0x7b, 0x20, 0x7d});
        Assertions.assertThat(webhookEvent.getNextEligibleAt()).isEqualTo(WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT);
        Assertions.assertThat(webhookEvent.getRetryCount()).isEqualTo(2);
        Assertions.assertThat(webhookEvent.getDeliveryAttemptCount()).isZero();
        Assertions.assertThat(webhookEvent.getReplayCount()).isZero();
    }

    @Test
    void decodesAlternateArrayBlocksAndDoesNotInterpretOpaqueBytesAsText() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith(
                """
                {"name":"writerItems","type":{"type":"array","items":"int"}}
                """
        );
        GenericRecord genericRecord = WebhookEnvelopeFixtures.phaseOneEvent(WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA, WebhookEnvelopeFixtures.EVENT_ID);
        byte[] payloadBytes = HexFormat.of().parseHex("ffc08000");
        genericRecord.put("payload", ByteBuffer.wrap(payloadBytes));
        // A sized block of two ints, an unsized block of one int, then the terminator.
        byte[] datumBytes = WebhookEnvelopeFixtures.appendBytes(WebhookEnvelopeFixtures.writeDatum(genericRecord), HexFormat.of().parseHex("03040204020600"));
        WebhookEnvelopeFixtures.assertIdentityAndPayload(this.decode(writerSchema, datumBytes), WebhookEnvelopeFixtures.EVENT_ID, payloadBytes);
    }

    @ParameterizedTest
    @ValueSource(strings = {"808080801000", "ffffffff0f0000"})
    void projectsLargeZeroWidthWriterArrayInEitherBlockLayout(String blockHex) throws IOException {
        String phaseOneSchemaJson = WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA.toString();
        Schema writerSchema = new Schema.Parser().parse(phaseOneSchemaJson.replace(
                "{\"name\":\"retryCount\"",
                """
                {"name":"writerItems","type":{"type":"array","items":"null"}},{"name":"retryCount"
                """.stripTrailing()
        ));
        byte[] phaseOneDatumBytes = WebhookEnvelopeFixtures.phaseOneDatumWith();
        // Insert one block of 2^31 nulls before the final single-byte retry count.
        byte[] blockBytes = HexFormat.of().parseHex(blockHex);
        byte[] datumBytes = Arrays.copyOf(phaseOneDatumBytes, phaseOneDatumBytes.length + blockBytes.length);
        int retryCountOffset = phaseOneDatumBytes.length - 1;
        System.arraycopy(blockBytes, 0, datumBytes, retryCountOffset, blockBytes.length);
        datumBytes[datumBytes.length - 1] = phaseOneDatumBytes[retryCountOffset];

        WebhookEnvelopeFixtures.assertPhaseOneEvent(this.decode(writerSchema, datumBytes), WebhookEnvelopeFixtures.EVENT_ID);
    }

    @Test
    void projectsReusedZeroWidthRecordsWithoutSkippingConsumingFields() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith(
                """
                {"name":"writerItems","type":{"type":"array","items":{"type":"record","name":"Item","fields":[
                    {"name":"tree","type":%s},{"name":"verified","type":"boolean"}
                ]}}}
                """.formatted(zeroWidthTreeSchemaJson())
        );
        // The two items' trees are empty on the wire. Only the block count, booleans, and terminator are encoded.
        byte[] datumBytes = WebhookEnvelopeFixtures.phaseOneDatumWith(HexFormat.of().parseHex("04010000"));

        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(Duration.ofSeconds(5), () -> WebhookEnvelopeFixtures.assertPhaseOneEvent(this.decode(writerSchema, datumBytes), WebhookEnvelopeFixtures.EVENT_ID));

        datumBytes[datumBytes.length - 2] = 2;
        this.assertMalformed(writerSchema, datumBytes);
    }

    @Test
    void projectsDeepRecursiveWriterOnlyDataAndChecksEveryField() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith(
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
        byte[] datumBytes = WebhookEnvelopeFixtures.phaseOneDatumWith(chainBytes);

        WebhookEnvelopeFixtures.assertPhaseOneEvent(this.decode(writerSchema, datumBytes), WebhookEnvelopeFixtures.EVENT_ID);

        chainBytes[depth + 1] = 2; // The innermost Link writes its boolean first, immediately after the null index.
        this.assertMalformed(writerSchema, WebhookEnvelopeFixtures.phaseOneDatumWith(chainBytes));
    }

    @Test
    void rejectsNonterminatingRecordWithoutConsumingDatumBytes() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith(
                """
                {"name":"writerLoop","type":{"type":"record","name":"Loop","fields":[{"name":"next","type":"Loop"}]}}
                """
        );
        this.assertMalformed(writerSchema, WebhookEnvelopeFixtures.phaseOneDatumWith());
    }

    @Test
    void decodesSizedMapBlockWithUtf8KeyAndOpaqueFixedValue() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith(
                """
                {"name":"writerMap","type":{"type":"map","values":{"type":"fixed","name":"OpaquePair","size":2}}}
                """
        );
        byte[] datumBytes = WebhookEnvelopeFixtures.phaseOneDatumWith(HexFormat.of().parseHex("010e08f09f9a80ff8000"));
        WebhookEnvelopeFixtures.assertPhaseOneEvent(this.decode(writerSchema, datumBytes), WebhookEnvelopeFixtures.EVENT_ID);
    }

    @Test
    void decodesNestedSizedBlocksAndContinuesIntoFollowingBlocks() throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith(
                """
                {"name":"writerMap","type":{"type":"map","values":{"type":"array","items":"int"}}}
                """
        );
        // A sized map block for a=[1,2] with two array blocks, then an unsized block for b=[].
        byte[] datumBytes = WebhookEnvelopeFixtures.phaseOneDatumWith(HexFormat.of().parseHex("011002610102020204000202620000"));
        WebhookEnvelopeFixtures.assertPhaseOneEvent(this.decode(writerSchema, datumBytes), WebhookEnvelopeFixtures.EVENT_ID);
    }

    @ParameterizedTest
    @MethodSource("incompatibleSchemas")
    void rejectsIncompatibleWriterSchemaEvenWhenAvroAllowsPromotion(Schema writerSchema) {
        assertFailure(() -> this.decode(writerSchema, new byte[]{1}), INCOMPATIBLE_SCHEMA);
    }

    private static Stream<Schema> incompatibleSchemas() {
        String phaseOneSchemaJson = WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA.toString();
        return Stream.of(
                new Schema.Parser().parse("\"string\""),
                new Schema.Parser().parse(phaseOneSchemaJson.replace("gregor.avro", "different.avro")),
                new Schema.Parser().parse(phaseOneSchemaJson.replace("timestamp-millis", "timestamp-micros")),
                new Schema.Parser().parse(phaseOneSchemaJson.replace("\"endpointId\",\"type\":\"string\"", "\"endpointId\",\"type\":\"bytes\"")),
                new Schema.Parser().parse(phaseOneSchemaJson.replace("\"endpointId\",\"type\":\"string\"", "\"endpointId\",\"type\":[\"string\",\"bytes\"]")),
                new Schema.Parser().parse(phaseOneSchemaJson.replace("\"payload\",\"type\":\"bytes\"", "\"payload\",\"type\":\"string\"")),
                new Schema.Parser().parse(phaseOneSchemaJson.replace("\"name\":\"endpointId\"", "\"name\":\"otherId\"")),
                WebhookEnvelopeFixtures.phaseOneSchemaWith(
                        """
                        {"name":"nextEligibleAt","type":["null","long"],"default":null}
                        """
                )
        );
    }

    @ParameterizedTest(name = "rejects {0}")
    @MethodSource("malformedWriterOnlyFields")
    void rejectsMalformedWriterOnlyFields(String description, String writerTypeJson, String fieldHex) throws IOException {
        Schema writerSchema = WebhookEnvelopeFixtures.phaseOneSchemaWith("{\"name\":\"privateWriterField\",\"type\":" + writerTypeJson + "}");
        byte[] datumBytes = WebhookEnvelopeFixtures.phaseOneDatumWith(HexFormat.of().parseHex(fieldHex));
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
        Schema writerSchema = WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA;
        byte[] datumBytes = WebhookEnvelopeFixtures.phaseOneDatumWith();
        this.assertMalformed(writerSchema, Arrays.copyOf(datumBytes, datumBytes.length - 1));
        this.assertMalformed(writerSchema, WebhookEnvelopeFixtures.appendBytes(datumBytes, new byte[]{0}));
        // The datum starts with the single-byte Avro length of a 36-byte UUID string.
        datumBytes[1] = (byte) 0xff;
        this.assertMalformed(writerSchema, datumBytes);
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
