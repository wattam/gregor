package gregor.avro;

import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;

import java.util.Objects;

public class ConfluentAvroValueSerializer extends KafkaAvroSerializer {

    @Override
    public byte[] serialize(String topicName, Object record) {
        return this.serialize(topicName, null, record);
    }

    @Override
    public byte[] serialize(String topicName, Headers headers, Object record) {
        try {
            return WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> super.serialize(topicName, headers, record));
        } catch (RuntimeException | StackOverflowError exception) {
            for (Throwable throwable = exception; Objects.nonNull(throwable); throwable = throwable.getCause()) {
                if (throwable instanceof InterruptedException || throwable instanceof InterruptException) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            throw new SerializationException("Confluent Avro value serialization failed");
        }
    }
}
