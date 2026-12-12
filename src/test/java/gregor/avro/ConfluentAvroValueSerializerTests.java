package gregor.avro;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.util.Map;
import java.util.UUID;

class ConfluentAvroValueSerializerTests {

    @Test
    void bothOverloadsUseConfluentFramingWithoutAHeaderIdentifier() {
        String registryUrl = "mock://" + UUID.randomUUID();
        String topic = "value-serde-test";
        WebhookEvent webhookEvent = WebhookEnvelopeFixtures.currentEvent(WebhookEnvelopeFixtures.EVENT_ID, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT);
        RecordHeaders recordHeaders = new RecordHeaders();
        try (ConfluentAvroValueSerializer confluentAvroValueSerializer = new ConfluentAvroValueSerializer(); KafkaAvroDeserializer kafkaAvroDeserializer = new KafkaAvroDeserializer()) {
            confluentAvroValueSerializer.configure(
                    Map.of(
                            "schema.registry.url", registryUrl,
                            "value.schema.id.serializer", "io.confluent.kafka.serializers.schema.id.PrefixSchemaIdSerializer"
                    ),
                    false
            );
            kafkaAvroDeserializer.configure(Map.of("schema.registry.url", registryUrl), false);
            byte[] valueBytes = confluentAvroValueSerializer.serialize(topic, recordHeaders, webhookEvent);
            ByteBuffer byteBuffer = ByteBuffer.wrap(valueBytes);

            Assertions.assertThat(byteBuffer.get()).isZero();
            Assertions.assertThat(byteBuffer.getInt()).isPositive();
            Assertions.assertThat(recordHeaders).isEmpty();
            Assertions.assertThat(confluentAvroValueSerializer.serialize(topic, webhookEvent)).containsExactly(valueBytes);
            GenericRecord decodedGenericRecord = (GenericRecord) kafkaAvroDeserializer.deserialize(topic, valueBytes);
            Assertions.assertThat(decodedGenericRecord.get("eventId").toString()).isEqualTo(WebhookEnvelopeFixtures.EVENT_ID);
            Assertions.assertThat(decodedGenericRecord.get("retryCount")).isEqualTo(3);
            Assertions.assertThat(decodedGenericRecord.get("replayCount")).isEqualTo(1);
        }
    }

    @Test
    void wrapsNoninterruptionFailuresWithoutCauses() {
        try (ConfluentAvroValueSerializer confluentAvroValueSerializer = new ConfluentAvroValueSerializer()) {
            confluentAvroValueSerializer.configure(Map.of("schema.registry.url", "mock://" + UUID.randomUUID()), false);
            Assertions.assertThatExceptionOfType(SerializationException.class)
                    .isThrownBy(() -> confluentAvroValueSerializer.serialize("value-serde-test", new Object()))
                    .withMessage("Confluent Avro value serialization failed").withNoCause();
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isFalse();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void sanitizesStackOverflowAndRestoresNestedInterruption() {
        try (ConfluentAvroValueSerializer confluentAvroValueSerializer = new ConfluentAvroValueSerializer()) {
            confluentAvroValueSerializer.configure(Map.of("schema.registry.url", "mock://" + UUID.randomUUID()), false);
            GenericRecord genericRecord = Mockito.mock(GenericRecord.class);
            StackOverflowError stackOverflowError = new StackOverflowError("private schema");
            stackOverflowError.initCause(new InterruptedException("private detail"));
            Mockito.when(genericRecord.getSchema()).thenThrow(stackOverflowError);

            Assertions.assertThatExceptionOfType(SerializationException.class)
                    .isThrownBy(() -> confluentAvroValueSerializer.serialize("value-serde-test", genericRecord))
                    .withMessage("Confluent Avro value serialization failed")
                    .withNoCause();
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void restoresInterruptionWithoutRetainingTheCause(boolean kafkaInterrupt) {
        try (ConfluentAvroValueSerializer confluentAvroValueSerializer = new ConfluentAvroValueSerializer()) {
            confluentAvroValueSerializer.configure(Map.of("schema.registry.url", "mock://" + UUID.randomUUID()), false);
            Throwable interruption = kafkaInterrupt ? new InterruptException("private Kafka detail") : new InterruptedException("private driver detail");
            Thread.interrupted(); // Kafka's exception can set the flag when constructed, before the simulated failure.
            GenericRecord genericRecord = Mockito.mock(GenericRecord.class);
            Mockito.when(genericRecord.getSchema()).thenThrow(new IllegalStateException("private schema", interruption));
            Assertions.assertThatExceptionOfType(SerializationException.class)
                    .isThrownBy(() -> confluentAvroValueSerializer.serialize("value-serde-test", new RecordHeaders(), genericRecord))
                    .withMessage("Confluent Avro value serialization failed").withNoCause();
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
