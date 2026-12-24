package gregor.integration;

import gregor.avro.DeliveryAttempt;
import gregor.avro.WebhookEvent;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.schema.id.PrefixSchemaIdDeserializer;
import lombok.NoArgsConstructor;
import org.apache.camel.CamelContext;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.camel.component.kafka.KafkaEndpoint;
import org.apache.camel.spi.RouteController;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.assertj.core.api.Assertions;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

@NoArgsConstructor
final class KafkaTestRecords {

    private static final String[] RETRY_TOPICS = {"webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h"};

    static AdminClient adminClient() {
        return AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers()));
    }

    static KafkaProducer<String, byte[]> rawProducer() {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"
        ));
    }

    static Map<TopicPartition, Long> endOffsets(AdminClient adminClient, String... topics) throws Exception {
        Map<TopicPartition, OffsetSpec> partitions = adminClient.describeTopics(List.of(topics))
                .allTopicNames().get(5, TimeUnit.SECONDS).values().stream()
                .flatMap(topicDescription -> topicDescription.partitions().stream().map(topicPartitionInfo -> new TopicPartition(topicDescription.name(), topicPartitionInfo.partition())))
                .collect(Collectors.toMap(topicPartition -> topicPartition, _ -> OffsetSpec.latest()));
        return adminClient.listOffsets(partitions).all().get(5, TimeUnit.SECONDS).entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().offset()));
    }

    static Map<TopicPartition, Long> retryEndOffsets(AdminClient adminClient) throws Exception {
        return endOffsets(adminClient, RETRY_TOPICS);
    }

    static Map<TopicPartition, Long> forTopic(Map<TopicPartition, Long> offsets, String topic) {
        return offsets.entrySet().stream().filter(entry -> Objects.equals(entry.getKey().topic(), topic)).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    static void drainRetries(AdminClient adminClient, RouteController routeController, Map<TopicPartition, Long> offsetsBefore, AtomicReference<Instant> currentInstantReference) throws Exception {
        Map<TopicPartition, Long> pendingOffsets = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> entry : retryEndOffsets(adminClient).entrySet()) {
            TopicPartition topicPartition = entry.getKey();
            long endOffset = entry.getValue();
            if (endOffset > offsetsBefore.get(topicPartition) && committedOffset(adminClient, topicPartition) < endOffset) {
                pendingOffsets.put(topicPartition, endOffset);
            }
        }
        if (pendingOffsets.isEmpty()) {
            return;
        }

        List<String> routes = pendingOffsets.keySet().stream().map(topicPartition -> consumerRoute(topicPartition.topic())).distinct().toList();
        // A retry consumer already waiting will not recalculate its delay until it restarts.
        for (String route : routes) {
            if (!routeController.getRouteStatus(route).isStopped()) {
                stopRetryConsumer(routeController, route);
            }
        }
        currentInstantReference.updateAndGet(instant -> instant.plus(Duration.ofDays(1)));
        for (String route : routes) {
            routeController.startRoute(route);
        }
        for (Map.Entry<TopicPartition, Long> entry : pendingOffsets.entrySet()) {
            awaitCommit(adminClient, entry.getKey(), entry.getValue() - 1);
        }
    }

    // Gives every application consumer a private group that starts at the supplied offsets.
    static void isolateConsumerGroups(CamelContext camelContext, String groupPrefix, Map<TopicPartition, Long> offsets) {
        isolateConsumerGroups(camelContext, groupPrefix, offsets, new DefaultKafkaClientFactory());
    }

    static void isolateConsumerGroups(CamelContext camelContext, String groupPrefix, Map<TopicPartition, Long> offsets, KafkaClientFactory kafkaClientFactory) {
        Set<String> initializedGroupIds = ConcurrentHashMap.newKeySet();
        KafkaClientFactory fixtureKafkaClientFactory = new DefaultKafkaClientFactory() {
            @Override
            public Consumer<?, ?> getConsumer(Properties properties) {
                String topic = properties.getProperty(ConsumerConfig.GROUP_ID_CONFIG);
                String groupId = groupPrefix + topic;
                // Camel reuses its properties when it replaces a consumer, so they must keep the original group.
                Properties isolatedProperties = new Properties();
                isolatedProperties.putAll(properties);
                isolatedProperties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
                Consumer<?, ?> consumer = kafkaClientFactory.getConsumer(isolatedProperties);
                // Seed each group once. A restarted consumer resumes from its committed offset.
                if (initializedGroupIds.add(groupId)) {
                    Map<TopicPartition, OffsetAndMetadata> topicOffsets = offsets
                            .entrySet()
                            .stream()
                            .filter(entry -> Objects.equals(entry.getKey().topic(), topic))
                            .collect(Collectors.toMap(Map.Entry::getKey, entry -> new OffsetAndMetadata(entry.getValue())));
                    consumer.assign(topicOffsets.keySet());
                    consumer.commitSync(topicOffsets, Duration.ofSeconds(10));
                    consumer.unsubscribe();
                }
                return consumer;
            }

            @Override
            public Producer<?, ?> getProducer(Properties properties) {
                return kafkaClientFactory.getProducer(properties);
            }
        };
        camelContext.getComponent("kafka", KafkaComponent.class).setKafkaClientFactory(fixtureKafkaClientFactory);
        for (String topic : DeadLetterTestRecords.APPLICATION_TOPICS) {
            KafkaEndpoint kafkaEndpoint = (KafkaEndpoint) camelContext.getRoute(consumerRoute(topic)).getEndpoint();
            kafkaEndpoint.setKafkaClientFactory(fixtureKafkaClientFactory);
        }
    }

    // Moves the shared application groups past records that earlier test classes left behind.
    static void skipBacklog() throws Exception {
        try (AdminClient adminClient = adminClient()) {
            Set<String> existingTopics = adminClient.listTopics().names().get(5, TimeUnit.SECONDS);
            for (String topic : DeadLetterTestRecords.APPLICATION_TOPICS) {
                if (existingTopics.contains(topic)) {
                    Map<TopicPartition, OffsetAndMetadata> topicOffsets = endOffsets(adminClient, topic).entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> new OffsetAndMetadata(entry.getValue())));
                    adminClient.alterConsumerGroupOffsets(topic, topicOffsets).all().get(10, TimeUnit.SECONDS);
                }
            }
        }
    }

    static String consumerRoute(String topic) {
        return "kafka:" + topic + "?groupId=" + topic;
    }

    static void stopRetryConsumer(RouteController routeController, String routeId) throws Exception {
        Assertions.assertThat(routeController.stopRoute(routeId, 1, TimeUnit.SECONDS, false)).as("retry consumer %s is stopped", routeId).isTrue();
    }

    static KafkaProducer<String, Object> confluentProducer() {
        return new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all",
                "schema.registry.url", registryUrl(),
                "value.schema.id.serializer", "io.confluent.kafka.serializers.schema.id.PrefixSchemaIdSerializer"
        ));
    }

    static KafkaConsumer<String, Object> consumer(Map<TopicPartition, Long> offsets) {
        return consumer(
                offsets,
                Map.of(
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class,
                        "schema.registry.url", registryUrl(),
                        "specific.avro.reader", true,
                        "value.schema.id.deserializer", PrefixSchemaIdDeserializer.class
                )
        );
    }

    static KafkaConsumer<String, byte[]> rawConsumer(Map<TopicPartition, Long> offsets) {
        return consumer(offsets, Map.of(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class));
    }

    private static <T> KafkaConsumer<String, T> consumer(Map<TopicPartition, Long> offsets, Map<String, Object> valueProperties) {
        Map<String, Object> properties = new HashMap<>(valueProperties);
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "gregor-test-observer-" + UUID.randomUUID());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        // A closing consumer waits for its pending fetch.
        properties.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 50);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        KafkaConsumer<String, T> kafkaConsumer = new KafkaConsumer<>(properties);
        kafkaConsumer.assign(offsets.keySet());
        offsets.forEach(kafkaConsumer::seek);
        return kafkaConsumer;
    }

    static ConsumerRecord<String, byte[]> awaitRawRecord(KafkaConsumer<String, byte[]> kafkaConsumer, TopicPartition topicPartition, long offset) {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            for (ConsumerRecord<String, byte[]> consumerRecord : kafkaConsumer.poll(Duration.ofMillis(200)).records(topicPartition)) {
                if (consumerRecord.offset() == offset) {
                    return consumerRecord;
                }
            }
        }
        throw new AssertionError("Kafka record was not observed at " + topicPartition + ":" + offset);
    }

    static ConsumerRecord<String, Object> awaitRecord(KafkaConsumer<String, Object> kafkaConsumer, String eventId) {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            for (ConsumerRecord<String, Object> consumerRecord : kafkaConsumer.poll(Duration.ofMillis(200))) {
                if (matchesEvent(consumerRecord.value(), eventId)) {
                    return consumerRecord;
                }
            }
        }
        throw new AssertionError("Kafka record was not observed for event " + eventId);
    }

    static long committedOffset(AdminClient adminClient, ConsumerRecord<String, Object> inputConsumerRecord) throws Exception {
        return committedOffset(adminClient, new TopicPartition(inputConsumerRecord.topic(), inputConsumerRecord.partition()));
    }

    static void awaitCommit(AdminClient adminClient, ConsumerRecord<String, Object> inputConsumerRecord) throws Exception {
        awaitCommit(adminClient, new TopicPartition(inputConsumerRecord.topic(), inputConsumerRecord.partition()), inputConsumerRecord.offset());
    }

    static void awaitPublishedCommits(AdminClient adminClient, String topic, Map<TopicPartition, Long> offsetsBefore) throws Exception {
        for (Map.Entry<TopicPartition, Long> entry : endOffsets(adminClient, topic).entrySet()) {
            if (entry.getValue() > offsetsBefore.get(entry.getKey())) {
                awaitCommit(adminClient, entry.getKey(), entry.getValue() - 1);
            }
        }
    }

    static void awaitCommit(AdminClient adminClient, String groupId, ConsumerRecord<String, Object> consumerRecord) throws Exception {
        awaitCommit(adminClient, groupId, new TopicPartition(consumerRecord.topic(), consumerRecord.partition()), consumerRecord.offset());
    }

    static void awaitCommit(AdminClient adminClient, TopicPartition topicPartition, long recordOffset) throws Exception {
        awaitCommit(adminClient, topicPartition.topic(), topicPartition, recordOffset);
    }

    static void awaitCommit(AdminClient adminClient, String groupId, TopicPartition topicPartition, long recordOffset) throws Exception {
        Instant deadline = Instant.now().plusSeconds(20);
        while (Instant.now().isBefore(deadline)) {
            if (committedOffset(adminClient, groupId, topicPartition) > recordOffset) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("Offset " + recordOffset + " was not committed by " + groupId + " on " + topicPartition);
    }

    private static long committedOffset(AdminClient adminClient, TopicPartition topicPartition) throws Exception {
        return committedOffset(adminClient, topicPartition.topic(), topicPartition);
    }

    static long committedOffset(AdminClient adminClient, String groupId, TopicPartition topicPartition) throws Exception {
        OffsetAndMetadata offsetAndMetadata = adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(topicPartition);
        return Objects.isNull(offsetAndMetadata) ? -1L : offsetAndMetadata.offset();
    }

    private static boolean matchesEvent(Object recordValue, String eventId) {
        return switch (recordValue) {
            case WebhookEvent webhookEvent -> Objects.equals(eventId, webhookEvent.getEventId());
            case DeliveryAttempt deliveryAttempt -> Objects.equals(eventId, deliveryAttempt.getEventId());
            default -> false;
        };
    }

    static String registryUrl() {
        return System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:" + System.getenv().getOrDefault("SCHEMA_REGISTRY_PORT", "8081"));
    }

    static String brokers() {
        return System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:" + System.getenv().getOrDefault("KAFKA_PORT", "9092"));
    }
}
