package gregor.integration;

import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.WebhookEnvelopeCodec;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.service.DeadLetterOccurrenceService;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import org.apache.avro.generic.GenericRecord;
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
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;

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
@ContextConfiguration(initializers = KafkaFixtureBrokerInitializer.class)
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
                Object inputRecord = attemptTopic ? DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), eventId, 1, "{}") : WebhookEnvelopeFixtures.currentEvent(eventId, 0, null);
                Map<TopicPartition, Long> offsets = KafkaTestRecords.endOffsets(adminClient, topic);
                try (KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(offsets); KafkaConsumer<String, byte[]> rawKafkaConsumer = KafkaTestRecords.rawConsumer(offsets)) {
                    String expectedKey = attemptTopic ? eventId : WebhookEnvelopeFixtures.ENDPOINT_ID;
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

        DeadLetterOccurrence occurrence = this.deadLetterOccurrenceRepository.findByEventIdAndReplayCount(eventId, 0).orElseThrow();
        Assertions.assertThat(occurrence.storedWebhookEnvelope()).isEqualTo(new StoredWebhookEnvelope(pinnedSchemaFixture.writerSchemaId(), datumBytes));
        Assertions.assertThat(occurrence.deadLetteredAt()).isEqualTo(recordTime);
        Assertions.assertThat(occurrence.replayAccepted()).isFalse();

        try (var freshContext = LiveTestApplication.start("30d")) {
            WebhookEvent webhookEvent = freshContext.getBean(WebhookEnvelopeCodec.class).decode(occurrence.storedWebhookEnvelope());
            WebhookEnvelopeFixtures.assertPhaseOneEvent(webhookEvent, eventId.toString());
        }
    }

    @Test
    void registryRestartKeepsExistingKafkaValuesAndSchemaIdsWithoutRegistration() throws Exception {
        String eventId = UUID.randomUUID().toString();
        String eventTopic = "gregor-it-old-events-" + UUID.randomUUID();
        String attemptTopic = "gregor-it-old-attempts-" + UUID.randomUUID();
        List<String> topics = List.of(eventTopic, attemptTopic);
        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            adminClient.createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList()).all().get(15, TimeUnit.SECONDS);
            try {
                List<RecordMetadata> records;
                try (KafkaProducer<String, Object> kafkaProducer = KafkaTestRecords.confluentProducer()) {
                    GenericRecord olderEvent = WebhookEnvelopeFixtures.phaseOneEvent(WebhookEnvelopeFixtures.PHASE_ONE_WEBHOOK_EVENT_SCHEMA, eventId);
                    GenericRecord olderAttempt = DeliveryAttemptFixtures.phaseOneAttempt(eventId);
                    records = List.of(
                            kafkaProducer.send(new ProducerRecord<>(eventTopic, eventId, olderEvent)).get(15, TimeUnit.SECONDS),
                            kafkaProducer.send(new ProducerRecord<>(attemptTopic, eventId, olderAttempt)).get(15, TimeUnit.SECONDS)
                    );
                }

                List<WireRecord> beforeRestart = new ArrayList<>();
                for (RecordMetadata recordMetadata : records) {
                    beforeRestart.add(readWire(recordMetadata));
                }
                runCompose("restart", "schema-registry");
                runCompose("up", "-d", "--wait");

                try (RestService freshRestService = new RestService(KafkaTestRecords.registryUrl()); var freshContext = LiveTestApplication.start("30d")) {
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
                            Object decodedValue = KafkaTestRecords.awaitRecord(freshConsumer, eventId).value();
                            if (index == 0) {
                                WebhookEnvelopeFixtures.assertPhaseOneEvent((WebhookEvent) decodedValue, eventId);
                                WebhookEnvelopeFixtures.assertPhaseOneEvent(freshReader.readWebhookEvent(afterRestart.valueBytes()), eventId);
                            } else {
                                assertAttemptDefaults((DeliveryAttempt) decodedValue, eventId);
                                assertAttemptDefaults(freshReader.readDeliveryAttempt(afterRestart.valueBytes()), eventId);
                            }
                        }
                    }
                }
            } finally {
                adminClient.deleteTopics(topics).all().get(15, TimeUnit.SECONDS);
            }
        }
    }

    private static void assertAttemptDefaults(DeliveryAttempt deliveryAttempt, String eventId) {
        Assertions.assertThat(deliveryAttempt.getEventId()).isEqualTo(eventId);
        Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(2);
        Assertions.assertThat(deliveryAttempt.getLatencyMs()).isEqualTo(25L);
        Assertions.assertThat(deliveryAttempt.getHttpStatus()).isNull();
        Assertions.assertThat(deliveryAttempt.getRetryCount()).isZero();
        Assertions.assertThat(deliveryAttempt.getReplayCount()).isZero();
        Assertions.assertThat(deliveryAttempt.getDeadLettered()).isFalse();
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

    private static void runCompose(String... arguments) throws Exception {
        List<String> command = new ArrayList<>(List.of("docker", "compose"));
        command.addAll(List.of(arguments));
        Process process = new ProcessBuilder(command).inheritIO().start();
        try {
            Assertions.assertThat(process.waitFor(90, TimeUnit.SECONDS)).as("completion of %s", command).isTrue();
            Assertions.assertThat(process.exitValue()).as("exit status of %s", command).isZero();
        } finally {
            process.destroyForcibly();
        }
    }

    private record WireRecord(int writerSchemaId, byte[] datumBytes, byte[] valueBytes) {
    }
}
