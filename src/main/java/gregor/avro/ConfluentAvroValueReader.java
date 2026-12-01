package gregor.avro;

import gregor.dto.StoredWebhookEnvelope;
import gregor.exception.InvalidWebhookEnvelopeException;
import lombok.RequiredArgsConstructor;
import org.apache.avro.Schema;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

@Component
@RequiredArgsConstructor
public class ConfluentAvroValueReader {

    private static final int PREFIX_LENGTH = 1 + Integer.BYTES;

    private final WebhookEnvelopeCodec webhookEnvelopeCodec;
    private final ConfluentWriterSchemaResolver confluentWriterSchemaResolver;
    private final AvroDatumDecoder avroDatumDecoder = new AvroDatumDecoder();

    public StoredWebhookEnvelope unframeWebhookEvent(byte[] valueBytes) {
        if (Objects.isNull(valueBytes) || valueBytes.length <= PREFIX_LENGTH || valueBytes[0] != 0) {
            throw new InvalidWebhookEnvelopeException("Confluent Avro value framing is malformed");
        }
        int writerSchemaId = ByteBuffer.wrap(valueBytes).getInt(1);
        if (writerSchemaId <= 0) {
            throw new InvalidWebhookEnvelopeException("Confluent Avro value framing is malformed");
        }
        return new StoredWebhookEnvelope(writerSchemaId, Arrays.copyOfRange(valueBytes, PREFIX_LENGTH, valueBytes.length));
    }

    public WebhookEvent readWebhookEvent(byte[] valueBytes) {
        return this.webhookEnvelopeCodec.decode(this.unframeWebhookEvent(valueBytes));
    }

    public DeliveryAttempt readDeliveryAttempt(byte[] valueBytes) {
        StoredWebhookEnvelope storedWebhookEnvelope = this.unframeWebhookEvent(valueBytes);
        Schema writerSchema = this.confluentWriterSchemaResolver.resolve(storedWebhookEnvelope.writerSchemaId());
        return this.avroDatumDecoder.decodeDatum(writerSchema, storedWebhookEnvelope.datumBytes(), DeliveryAttempt.class, DeliveryAttempt.getClassSchema(), "Delivery attempt");
    }
}
