package gregor.avro;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class DeliveryAttemptFixtures {

    public static final Schema PHASE_ONE_DELIVERY_ATTEMPT_SCHEMA = new Schema.Parser().parse(
            """
            {
                "type": "record",
                "name": "DeliveryAttempt",
                "namespace": "gregor.avro",
                "fields": [
                    {"name": "attemptId", "type": "string"},
                    {"name": "eventId", "type": "string"},
                    {"name": "tenantId", "type": "string"},
                    {"name": "endpointId", "type": "string"},
                    {"name": "eventType", "type": "string"},
                    {"name": "attemptNumber", "type": "int"},
                    {
                        "name": "outcome",
                        "type": {
                            "type": "enum",
                            "name": "DeliveryOutcome",
                            "symbols": ["SUCCEEDED", "RETRYABLE_FAILURE", "PERMANENT_FAILURE"]
                        }
                    },
                    {"name": "httpStatus", "type": ["null", "int"], "default": null},
                    {"name": "latencyMs", "type": "long"},
                    {"name": "attemptedAt", "type": {"type": "long", "logicalType": "timestamp-millis"}},
                    {"name": "details", "type": "bytes"}
                ]
            }
            """
    );

    public static DeliveryAttempt attempt(String attemptId, String eventId, int attemptNumber, String details) {
        return new DeliveryAttempt(
                attemptId,
                eventId,
                WebhookEnvelopeFixtures.TENANT_ID,
                WebhookEnvelopeFixtures.ENDPOINT_ID,
                "delivery.test",
                attemptNumber,
                DeliveryOutcome.RETRYABLE_FAILURE,
                null,
                25L,
                Instant.parse("2026-01-01T12:00:00.123Z"),
                ByteBuffer.wrap(details.getBytes(StandardCharsets.UTF_8)),
                2,
                1,
                true
        );
    }

    public static GenericRecord phaseOneAttempt(String eventId) {
        GenericRecord genericRecord = new GenericData.Record(PHASE_ONE_DELIVERY_ATTEMPT_SCHEMA);
        genericRecord.put("attemptId", "00000000-0000-0000-0000-000000000020");
        genericRecord.put("eventId", eventId);
        genericRecord.put("tenantId", "00000000-0000-0000-0000-000000000001");
        genericRecord.put("endpointId", "00000000-0000-0000-0000-000000000002");
        genericRecord.put("eventType", "compatibility.attempt");
        genericRecord.put("attemptNumber", 2);
        Schema outcomeSchema = PHASE_ONE_DELIVERY_ATTEMPT_SCHEMA.getField("outcome").schema();
        genericRecord.put("outcome", new GenericData.EnumSymbol(outcomeSchema, "RETRYABLE_FAILURE"));
        genericRecord.put("httpStatus", null);
        genericRecord.put("latencyMs", 25L);
        genericRecord.put("attemptedAt", Instant.parse("2026-07-10T12:00:01Z").toEpochMilli());
        genericRecord.put("details", ByteBuffer.wrap("{\"type\":\"HTTP_FAILURE\"}".getBytes(StandardCharsets.UTF_8)));
        return genericRecord;
    }
}
