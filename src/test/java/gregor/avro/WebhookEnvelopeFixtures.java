package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.avro.Schema;
import org.apache.avro.SchemaParser;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.IndexedRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificData;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.commons.lang3.StringUtils;
import org.assertj.core.api.Assertions;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Arrays;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class WebhookEnvelopeFixtures {

    public static final String EVENT_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    public static final String EVENT_TYPE = "delivery.\uD83D\uDE80";
    public static final String TENANT_ID = "00000000-0000-0000-0000-000000000001";
    public static final String ENDPOINT_ID = "00000000-0000-0000-0000-000000000002";
    public static final Instant CREATED_AT = Instant.parse("2026-07-10T11:59:13.217Z");
    public static final Instant NEXT_ELIGIBLE_AT = Instant.parse("2026-07-10T12:00:00.456Z");

    public static WebhookEvent currentEvent(String eventId, int replayCount, Instant nextEligibleAt) {
        return WebhookEvent
                .newBuilder()
                .setEventId(eventId)
                .setEventType(EVENT_TYPE)
                .setTenantId(TENANT_ID)
                .setEndpointId(ENDPOINT_ID)
                .setCreatedAt(CREATED_AT)
                .setPayload(ByteBuffer.wrap(new byte[]{0x7b, 0x20, 0x7d}))
                .setRetryCount(3)
                .setNextEligibleAt(nextEligibleAt)
                .setDeliveryAttemptCount(4)
                .setReplayCount(replayCount)
                .build();
    }

    public static byte[] frame(int writerSchemaId, byte[] datumBytes) {
        return ByteBuffer.allocate(5 + datumBytes.length).put((byte) 0).putInt(writerSchemaId).put(datumBytes).array();
    }

    static Schema currentSchemaWith(String writerOnlyFieldsJson) {
        return SchemaParser.parseSingle(currentSchemaJsonWith(writerOnlyFieldsJson));
    }

    public static String currentSchemaJsonWith(String writerOnlyFieldsJson) {
        String currentSchemaJson = WebhookEvent.getClassSchema().toString();
        int fieldsEnd = StringUtils.lastIndexOf(currentSchemaJson, ']');
        return currentSchemaJson.substring(0, fieldsEnd) + "," + writerOnlyFieldsJson + currentSchemaJson.substring(fieldsEnd);
    }

    public static GenericRecord genericEvent(Schema writerSchema, String eventId, int replayCount, Instant nextEligibleAt) {
        WebhookEvent webhookEvent = currentEvent(eventId, replayCount, nextEligibleAt);
        GenericRecord genericRecord = new GenericData.Record(writerSchema);
        for (Schema.Field field : WebhookEvent.getClassSchema().getFields()) {
            Object value = webhookEvent.get(field.pos());
            genericRecord.put(field.name(), value instanceof Instant instant ? instant.toEpochMilli() : value);
        }
        return genericRecord;
    }

    public static byte[] writeDatum(IndexedRecord indexedRecord) throws IOException {
        DatumWriter<IndexedRecord> datumWriter = indexedRecord instanceof SpecificRecordBase specificRecordBase
                ? new SpecificDatumWriter<>(specificRecordBase.getSchema(), SpecificData.getForClass(specificRecordBase.getClass()))
                : new GenericDatumWriter<>(indexedRecord.getSchema());
        ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
        BinaryEncoder binaryEncoder = EncoderFactory.get().binaryEncoder(byteArrayOutputStream, null);
        datumWriter.write(indexedRecord, binaryEncoder);
        binaryEncoder.flush();
        return byteArrayOutputStream.toByteArray();
    }

    static void assertIdentityAndPayload(WebhookEvent webhookEvent, String eventId, byte[] payloadBytes) {
        Assertions.assertThat(webhookEvent.getEventId()).isEqualTo(eventId);
        Assertions.assertThat(webhookEvent.getEventType()).isEqualTo(EVENT_TYPE);
        Assertions.assertThat(webhookEvent.getTenantId()).isEqualTo(TENANT_ID);
        Assertions.assertThat(webhookEvent.getEndpointId()).isEqualTo(ENDPOINT_ID);
        Assertions.assertThat(webhookEvent.getCreatedAt()).isEqualTo(CREATED_AT);
        Assertions.assertThat(webhookEvent.getPayload()).isEqualTo(ByteBuffer.wrap(payloadBytes));
    }

    static byte[] currentDatumWith(byte... suffixBytes) throws IOException {
        return appendBytes(writeDatum(currentEvent(EVENT_ID, 1, NEXT_ELIGIBLE_AT)), suffixBytes);
    }

    static byte[] appendBytes(byte[] datumBytes, byte[] suffixBytes) {
        byte[] combinedBytes = Arrays.copyOf(datumBytes, datumBytes.length + suffixBytes.length);
        System.arraycopy(suffixBytes, 0, combinedBytes, datumBytes.length, suffixBytes.length);
        return combinedBytes;
    }
}
