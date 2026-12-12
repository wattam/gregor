package gregor.avro;

import gregor.component.Interrupts;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;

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
            Interrupts.restoreIfNeeded(exception);
            throw new SerializationException("Confluent Avro value serialization failed");
        }
    }
}
