package gregor.integration;

import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.service.DeadLetterOccurrenceService;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ContextConfiguration(initializers = LiveInfrastructureInitializer.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = "camel.main.auto-startup=false")
class ConfluentAvroIntegrationTests {

    @Autowired
    private ProducerTemplate producerTemplate;
    @Autowired
    private DeadLetterOccurrenceService deadLetterOccurrenceService;
    @Autowired
    private DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;

    @Test
    void writesStandardValuesOnEveryApplicationTopicForAnIndependentConfluentClient() throws Exception {
        try (AdminClient adminClient = KafkaTestRecords.adminClient(); RestService restService = new RestService(KafkaTestRecords.registryUrl())) {
            for (String topic : DeadLetterTestRecords.APPLICATION_TOPICS) {
                String eventId = UUID.randomUUID().toString();
                boolean attemptTopic = Objects.equals(topic, "persist-delivery-attempt");
                Object inputRecord = attemptTopic ? DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId, 1, null) : WebhookEnvelopeFixtures.currentEvent(eventId, 0, null);
                Map<TopicPartition, Long> offsets = KafkaTestRecords.endOffsets(adminClient, topic);
                try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(offsets); KafkaConsumer<String, byte[]> rawKafkaConsumer = KafkaTestRecords.rawConsumer(offsets)) {
                    String expectedKey = WebhookEnvelopeFixtures.ENDPOINT_ID;
                    this.producerTemplate.sendBodyAndHeader("kafka:" + topic, inputRecord, KafkaConstants.KEY, expectedKey);
                    ConsumerRecord<String, Object> record = KafkaTestRecords.awaitRecord(kafkaConsumer, eventId);
                    byte[] valueBytes = KafkaTestRecords.awaitRawRecord(rawKafkaConsumer, new TopicPartition(topic, record.partition()), record.offset()).value();
                    int writerSchemaId = assertNumericPrefix(valueBytes);

                    Assertions.assertThat(record.value()).isEqualTo(inputRecord);
                    Assertions.assertThat(record.key()).isEqualTo(expectedKey);
                    Assertions.assertThat(restService.getId(writerSchemaId).getSchemaString()).contains(attemptTopic ? "DeliveryAttempt" : "WebhookEvent");
                    String valueSubject = topic + "-value";
                    List<Integer> subjectSchemaIds = new ArrayList<>();
                    for (int version : restService.getAllVersions(valueSubject)) {
                        subjectSchemaIds.add(restService.getVersion(valueSubject, version).getId());
                    }
                    Assertions.assertThat(subjectSchemaIds).as("schema IDs registered under %s", valueSubject).contains(writerSchemaId);
                }
            }

            Assertions.assertThat(adminClient.describeTopics(List.of("_schemas")).allTopicNames().get(10, TimeUnit.SECONDS).get("_schemas").partitions()).hasSize(1);
            ConfigResource topicConfigResource = new ConfigResource(ConfigResource.Type.TOPIC, "_schemas");
            Config config = adminClient.describeConfigs(List.of(topicConfigResource)).all().get(10, TimeUnit.SECONDS).get(topicConfigResource);
            Assertions.assertThat(config.get(TopicConfig.CLEANUP_POLICY_CONFIG).value()).isEqualTo("compact");
        }
    }

    @Test
    void decodesStoredDataThroughPinnedTransitiveReferencesAfterNewerVersionsExist() throws Exception {
        PinnedSchemaFixture pinnedSchemaFixture = PinnedSchemaFixture.register();
        UUID eventId = UUID.randomUUID();
        byte[] datumBytes = pinnedSchemaFixture.datum(eventId.toString());
        Instant recordTime = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        this.deadLetterOccurrenceService.persistKafkaRecord(WebhookEnvelopeFixtures.frame(pinnedSchemaFixture.writerSchemaId(), datumBytes), recordTime.toEpochMilli());

        DeadLetterOccurrence occurrence = this.deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(CassandraTestRows.deliveryKey(eventId), 0).orElseThrow();
        Assertions.assertThat(occurrence.storedWebhookEnvelope()).isEqualTo(new StoredWebhookEnvelope(pinnedSchemaFixture.writerSchemaId(), datumBytes));
        Assertions.assertThat(occurrence.deadLetteredAt()).isEqualTo(recordTime);
        Assertions.assertThat(occurrence.replayCountersValid()).isTrue();

        try (ConfigurableApplicationContext freshContext = LiveTestApplication.start("30d")) {
            WebhookEvent webhookEvent = freshContext.getBean(WebhookEnvelopeCodec.class).decode(occurrence.storedWebhookEnvelope());
            Assertions.assertThat(webhookEvent).isEqualTo(WebhookEnvelopeFixtures.currentEvent(eventId.toString(), 0, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT));
        }
    }

    @Test
    void registryRestartKeepsExistingKafkaValuesAndSchemaIdsWithoutRegistration() throws Exception {
        String eventId = UUID.randomUUID().toString();
        String eventTopic = "gregor-it-restart-events-" + UUID.randomUUID();
        String attemptTopic = "gregor-it-restart-attempts-" + UUID.randomUUID();
        List<String> topics = List.of(eventTopic, attemptTopic);
        List<Object> inputRecords = List.of(
                WebhookEnvelopeFixtures.currentEvent(eventId, 1, WebhookEnvelopeFixtures.NEXT_ELIGIBLE_AT),
                DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId, 2, new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null))
        );
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            adminClient.createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(15, TimeUnit.SECONDS);
            try {
                List<RecordMetadata> records;
                try (KafkaProducer<String, Object> kafkaProducer = KafkaTestRecords.confluentProducer()) {
                    records = List.of(
                            kafkaProducer.send(new ProducerRecord<>(eventTopic, WebhookEnvelopeFixtures.ENDPOINT_ID, inputRecords.get(0))).get(15, TimeUnit.SECONDS),
                            kafkaProducer.send(new ProducerRecord<>(attemptTopic, WebhookEnvelopeFixtures.ENDPOINT_ID, inputRecords.get(1))).get(15, TimeUnit.SECONDS)
                    );
                }

                List<WireRecord> beforeRestart = new ArrayList<>();
                for (RecordMetadata recordMetadata : records) {
                    beforeRestart.add(readWire(recordMetadata));
                }
                restartSchemaRegistry();

                try (
                        RestService freshRestService = new RestService(KafkaTestRecords.registryUrl());
                        ConfigurableApplicationContext freshContext = LiveTestApplication.start("30d")
                ) {
                    ConfluentAvroValueReader freshReader = freshContext.getBean(ConfluentAvroValueReader.class);
                    for (int index = 0; index < records.size(); index++) {
                        RecordMetadata recordMetadata = records.get(index);
                        WireRecord afterRestart = readWire(recordMetadata);
                        WireRecord original = beforeRestart.get(index);

                        Assertions.assertThat(afterRestart.writerSchemaId()).isEqualTo(original.writerSchemaId());
                        Assertions.assertThat(afterRestart.datumBytes()).containsExactly(original.datumBytes());
                        Assertions.assertThat(freshRestService.getVersion(recordMetadata.topic() + "-value", 1).getId()).isEqualTo(original.writerSchemaId());
                        TopicPartition topicPartition = new TopicPartition(recordMetadata.topic(), recordMetadata.partition());
                        try (KafkaConsumer<String, Object> freshConsumer = KafkaTestRecords.consumer(Map.of(topicPartition, recordMetadata.offset()))) {
                            Object expectedRecord = inputRecords.get(index);
                            Object decodedRecord = index == 0 ? freshReader.readWebhookEvent(afterRestart.valueBytes()) : freshReader.readDeliveryAttempt(afterRestart.valueBytes());
                            Assertions.assertThat(KafkaTestRecords.awaitRecord(freshConsumer, eventId).value()).isEqualTo(expectedRecord);
                            Assertions.assertThat(decodedRecord).isEqualTo(expectedRecord);
                        }
                    }
                }
            } finally {
                adminClient.deleteTopics(topics).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static WireRecord readWire(RecordMetadata recordMetadata) {
        TopicPartition topicPartition = new TopicPartition(recordMetadata.topic(), recordMetadata.partition());
        try (KafkaConsumer<String, byte[]> kafkaConsumer = KafkaTestRecords.rawConsumer(Map.of(topicPartition, recordMetadata.offset()))) {
            byte[] valueBytes = KafkaTestRecords.awaitRawRecord(kafkaConsumer, topicPartition, recordMetadata.offset()).value();
            return new WireRecord(assertNumericPrefix(valueBytes), Arrays.copyOfRange(valueBytes, 5, valueBytes.length), valueBytes);
        }
    }

    private static int assertNumericPrefix(byte[] valueBytes) {
        Assertions.assertThat(valueBytes.length).isGreaterThan(5);
        ByteBuffer byteBuffer = ByteBuffer.wrap(valueBytes);
        Assertions.assertThat(byteBuffer.get()).isZero();
        int writerSchemaId = byteBuffer.getInt();
        Assertions.assertThat(writerSchemaId).isPositive();
        return writerSchemaId;
    }

    private static void restartSchemaRegistry() throws Exception {
        Process process = new ProcessBuilder("docker", "compose", "restart", "schema-registry").inheritIO().start();
        try {
            Assertions.assertThat(process.waitFor(90, TimeUnit.SECONDS)).as("completion of the registry restart").isTrue();
            Assertions.assertThat(process.exitValue()).as("exit status of the registry restart").isZero();
        } finally {
            process.destroyForcibly();
        }
        Instant deadline = Instant.now().plusSeconds(90);
        try (RestService restService = new RestService(KafkaTestRecords.registryUrl())) {
            while (Instant.now().isBefore(deadline)) {
                try {
                    restService.getAllSubjects();
                    return;
                } catch (IOException | RestClientException exception) {
                    // The registry refuses requests until it has read its schema topic.
                }
                Thread.sleep(50L);
            }
        }
        throw new AssertionError("The registry did not become ready before the deadline");
    }

    private record WireRecord(int writerSchemaId, byte[] datumBytes, byte[] valueBytes) {}
}
