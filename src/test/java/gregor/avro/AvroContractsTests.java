package gregor.avro;

import gregor.config.OfflineKafkaTest;
import gregor.dto.StoredWebhookEnvelope;
import gregor.exception.InvalidWebhookEnvelopeException;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.entities.SchemaString;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.ClassSecurityValidator;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class AvroContractsTests {

    @Autowired
    private ConfluentAvroValueReader confluentAvroValueReader;
    @MockitoBean
    private RestService schemaRegistryRestService;

    @Test
    void rejectsClassesOutsideTheAllowlist() {
        Assertions.assertThatThrownBy(() -> ClassSecurityValidator.validate(AvroContractsTests.class)).isInstanceOf(SecurityException.class);
    }

    @Test
    void excludesSensitiveFieldsFromTheWireSchemas() {
        Assertions.assertThat(WebhookEvent.getClassSchema().getFields())
                .extracting(Schema.Field::name)
                .containsExactly("eventId", "eventType", "tenantId", "endpointId", "createdAt", "payload", "retryCount", "nextEligibleAt", "deliveryAttemptCount", "replayCount");
        Assertions.assertThat(DeliveryAttempt.getClassSchema().getFields())
                .extracting(Schema.Field::name)
                .containsExactly("attemptId", "eventId", "tenantId", "endpointId", "eventType", "attemptNumber", "outcome", "httpStatus", "latencyMs", "attemptedAt", "details", "retryCount", "replayCount", "deadLettered");
    }

    @Test
    void phaseOneWebhookFrameDeserializesWithDeliveryStateDefaults() throws Exception {
        Schema writerSchema = WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA;
        this.registeredSchema(17, writerSchema);
        GenericRecord genericRecord = WebhookEnvelopeFixtures.phaseOneEvent(writerSchema, WebhookEnvelopeFixtures.EVENT_ID);

        WebhookEvent webhookEvent = this.confluentAvroValueReader.readWebhookEvent(WebhookEnvelopeFixtures.frame(17, WebhookEnvelopeFixtures.writeDatum(genericRecord)));

        WebhookEnvelopeFixtures.assertPhaseOneEvent(webhookEvent, WebhookEnvelopeFixtures.EVENT_ID);
    }

    @Test
    void phaseOneDeliveryAttemptFrameDeserializesWithAuditDefaults() throws Exception {
        this.registeredSchema(18, DeliveryAttemptFixtures.PHASE_ONE_DELIVERY_ATTEMPT_SCHEMA);
        GenericRecord genericRecord = DeliveryAttemptFixtures.phaseOneAttempt("00000000-0000-0000-0000-000000000010");

        DeliveryAttempt deliveryAttempt = this.confluentAvroValueReader.readDeliveryAttempt(WebhookEnvelopeFixtures.frame(18, WebhookEnvelopeFixtures.writeDatum(genericRecord)));

        Assertions.assertThat(deliveryAttempt.getAttemptId()).isEqualTo("00000000-0000-0000-0000-000000000020");
        Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(DeliveryOutcome.RETRYABLE_FAILURE);
        Assertions.assertThat(deliveryAttempt.getHttpStatus()).isNull();
        Assertions.assertThat(deliveryAttempt.getAttemptedAt()).isEqualTo(Instant.parse("2026-07-10T12:00:01Z"));
        Assertions.assertThat(deliveryAttempt.getRetryCount()).isZero();
        Assertions.assertThat(deliveryAttempt.getReplayCount()).isZero();
        Assertions.assertThat(deliveryAttempt.getDeadLettered()).isFalse();
    }

    @Test
    void rejectsAnIncompatibleDeliveryAttemptWriterSchema() throws Exception {
        this.registeredSchema(19, Schema.create(Schema.Type.STRING));
        byte[] valueBytes = HexFormat.of().parseHex("00000000130241");

        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class).isThrownBy(() -> this.confluentAvroValueReader.readDeliveryAttempt(valueBytes)).withMessage("Delivery attempt writer schema is incompatible").withNoCause();
    }

    @Test
    void rejectsTrailingBytesAfterACompatibleDeliveryAttemptDatum() throws Exception {
        this.registeredSchema(20, DeliveryAttemptFixtures.PHASE_ONE_DELIVERY_ATTEMPT_SCHEMA);
        GenericRecord genericRecord = DeliveryAttemptFixtures.phaseOneAttempt(WebhookEnvelopeFixtures.EVENT_ID);
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(genericRecord);
        byte[] valueBytes = WebhookEnvelopeFixtures.frame(20, Arrays.copyOf(datumBytes, datumBytes.length + 1));

        Assertions.assertThatExceptionOfType(InvalidWebhookEnvelopeException.class).isThrownBy(() -> this.confluentAvroValueReader.readDeliveryAttempt(valueBytes)).withMessage("Delivery attempt datum is malformed").withNoCause();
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
        StoredWebhookEnvelope storedWebhookEnvelope = this.confluentAvroValueReader.unframeWebhookEvent(valueBytes);

        Assertions.assertThat(storedWebhookEnvelope.writerSchemaId()).isEqualTo(16_909_060);
        Assertions.assertThat(storedWebhookEnvelope.datumBytes()).containsExactly(0x00, 0xff, 0x7b);
        Mockito.verifyNoInteractions(this.schemaRegistryRestService);
    }

    private void registeredSchema(int writerSchemaId, Schema writerSchema) throws Exception {
        SchemaString schemaString = new SchemaString();
        schemaString.setSchemaString(writerSchema.toString());
        schemaString.setSchemaType("AVRO");
        schemaString.setReferences(List.of());
        Mockito.when(this.schemaRegistryRestService.getId(writerSchemaId)).thenReturn(schemaString);
    }
}
