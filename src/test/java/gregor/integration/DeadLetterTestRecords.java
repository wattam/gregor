package gregor.integration;

import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.assertj.core.api.Assertions;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class DeadLetterTestRecords {

    static final String GROUP_ID = "webhook-events-dead-letter";
    static final String ROUTE_ID = KafkaTestRecords.consumerRoute(GROUP_ID);
    static final List<String> APPLICATION_TOPICS = List.of("webhook-events", "persist-delivery-attempt", "webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h", GROUP_ID);

    static int registerCurrent() throws Exception {
        return register("gregor-it-current-webhook", WebhookEvent.getClassSchema().toString(), List.of());
    }

    static int register(String subject, String schemaJson, List<Map<String, Object>> references) throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        HttpRequest httpRequest = HttpRequest
                .newBuilder(URI.create(KafkaTestRecords.registryUrl() + "/subjects/" + subject + "/versions"))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(Map.of("schemaType", "AVRO", "schema", schemaJson, "references", references))))
                .build();
        try (HttpClient httpClient = HttpClient.newHttpClient()) {
            HttpResponse<String> httpResponse = httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
            Assertions.assertThat(httpResponse.statusCode()).as("register fixture subject %s", subject).isEqualTo(200);
            int writerSchemaId = objectMapper.readTree(httpResponse.body()).get("id").asInt();
            Assertions.assertThat(writerSchemaId).isPositive();
            return writerSchemaId;
        }
    }

    static GenericRecord terminalDatum(String eventId, int replayCount, Instant nextEligibleAt) {
        GenericRecord genericRecord = WebhookEnvelopeFixtures.phaseOneEvent(WebhookEvent.getClassSchema(), eventId);
        genericRecord.put("retryCount", 3);
        genericRecord.put("nextEligibleAt", Objects.isNull(nextEligibleAt) ? null : nextEligibleAt.toEpochMilli());
        genericRecord.put("deliveryAttemptCount", 4);
        genericRecord.put("replayCount", replayCount);
        return genericRecord;
    }

    static RecordMetadata send(KafkaProducer<String, byte[]> kafkaProducer, TopicPartition topicPartition, Instant timestamp, String key, byte[] valueBytes, Headers headers) throws Exception {
        return kafkaProducer.send(new ProducerRecord<>(topicPartition.topic(), topicPartition.partition(), timestamp.toEpochMilli(), key, valueBytes, headers)).get(10, TimeUnit.SECONDS);
    }
}
