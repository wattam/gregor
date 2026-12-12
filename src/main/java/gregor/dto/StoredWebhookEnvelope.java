package gregor.dto;

import gregor.component.ByteBuffers;
import gregor.exception.InvalidWebhookEnvelopeException;
import org.jspecify.annotations.NonNull;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

@SuppressWarnings("ClassCanBeRecord")
public final class StoredWebhookEnvelope {

    private final int writerSchemaId;
    private final byte[] datumBytes;

    public StoredWebhookEnvelope(int writerSchemaId, byte[] datumBytes) {
        this(writerSchemaId, Objects.isNull(datumBytes) ? null : ByteBuffer.wrap(datumBytes));
    }

    private StoredWebhookEnvelope(int writerSchemaId, ByteBuffer datumByteBuffer) {
        if (writerSchemaId <= 0) {
            throw new InvalidWebhookEnvelopeException("Webhook envelope writer schema ID must be positive");
        }
        if (Objects.isNull(datumByteBuffer) || !datumByteBuffer.hasRemaining()) {
            throw new InvalidWebhookEnvelopeException("Webhook envelope datum is malformed");
        }
        this.writerSchemaId = writerSchemaId;
        this.datumBytes = ByteBuffers.copyRemaining(datumByteBuffer);
    }

    public static StoredWebhookEnvelope fromBuffer(int writerSchemaId, ByteBuffer datumByteBuffer) {
        return new StoredWebhookEnvelope(writerSchemaId, datumByteBuffer);
    }

    public int writerSchemaId() {
        return this.writerSchemaId;
    }

    public ByteBuffer datumBuffer() {
        return ByteBuffer.wrap(this.datumBytes).asReadOnlyBuffer();
    }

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
