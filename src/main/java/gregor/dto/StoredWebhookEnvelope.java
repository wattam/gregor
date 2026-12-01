package gregor.dto;

import gregor.exception.InvalidWebhookEnvelopeException;
import org.jspecify.annotations.NonNull;

import java.util.Arrays;
import java.util.Objects;

public record StoredWebhookEnvelope(int writerSchemaId, byte[] datumBytes) {

    public StoredWebhookEnvelope {
        if (writerSchemaId <= 0) {
            throw new InvalidWebhookEnvelopeException("Webhook envelope writer schema ID must be positive");
        }
        if (Objects.isNull(datumBytes) || datumBytes.length == 0) {
            throw new InvalidWebhookEnvelopeException("Webhook envelope datum is malformed");
        }
        datumBytes = datumBytes.clone();
    }

    @Override
    public byte[] datumBytes() {
        return this.datumBytes.clone();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof StoredWebhookEnvelope storedWebhookEnvelope && this.writerSchemaId == storedWebhookEnvelope.writerSchemaId && Arrays.equals(this.datumBytes, storedWebhookEnvelope.datumBytes);
    }

    @Override
    public int hashCode() {
        return 31 * this.writerSchemaId + Arrays.hashCode(this.datumBytes);
    }

    @Override
    public @NonNull String toString() {
        return "StoredWebhookEnvelope[redacted]";
    }
}
