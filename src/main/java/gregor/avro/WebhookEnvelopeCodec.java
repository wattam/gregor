package gregor.avro;

import gregor.dto.StoredWebhookEnvelope;
import gregor.exception.InvalidWebhookEnvelopeException;
import lombok.RequiredArgsConstructor;
import org.apache.avro.Schema;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
@RequiredArgsConstructor
public class WebhookEnvelopeCodec {

    private final ConfluentWriterSchemaResolver confluentWriterSchemaResolver;
    private final AvroDatumDecoder avroDatumDecoder = new AvroDatumDecoder();

    public WebhookEvent decode(StoredWebhookEnvelope storedWebhookEnvelope) {
        if (Objects.isNull(storedWebhookEnvelope)) {
            throw new InvalidWebhookEnvelopeException("Webhook envelope is missing");
        }
        Schema writerSchema = this.confluentWriterSchemaResolver.resolve(storedWebhookEnvelope.writerSchemaId());
        return this.avroDatumDecoder.decodeDatum(writerSchema, storedWebhookEnvelope.datumBytes(), WebhookEvent.class, WebhookEvent.getClassSchema(), "Webhook envelope");
    }
}
