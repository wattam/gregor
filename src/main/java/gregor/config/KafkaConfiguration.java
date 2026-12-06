package gregor.config;

import gregor.avro.ReplayEventRecord;
import gregor.config.properties.KafkaTopicProperties;
import gregor.route.WebhookRoute;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import lombok.AllArgsConstructor;
import org.apache.camel.Ordered;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.camel.component.kafka.consumer.DefaultKafkaManualSyncCommit;
import org.apache.camel.component.kafka.consumer.KafkaManualCommitFactory;
import org.apache.camel.spi.ComponentCustomizer;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.TopicBuilder;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;

@AllArgsConstructor
@Configuration(proxyBeanMethods = false)
public class KafkaConfiguration {

    private final KafkaTopicProperties kafkaTopicProperties;

    @Bean
    public ComponentCustomizer kafkaComponentCustomizer(Environment environment) {
        Binder binder = Binder.get(environment);
        return ComponentCustomizer.builder(KafkaComponent.class).withOrder(Ordered.LOWEST).build(kafkaComponent -> {
            // Camel's Spring Kafka bridge misses indexed-only broker lists.
            if (Objects.isNull(kafkaComponent.getConfiguration().getBrokers()) && binder.bind("camel.component.kafka.bridge-spring-kafka-properties", Boolean.class).orElse(true)) {
                binder.bind("spring.kafka.bootstrap-servers", Bindable.listOf(String.class)).ifBound(brokers -> kafkaComponent.getConfiguration().setBrokers(String.join(",", brokers)));
            }

            Properties producerProperties = kafkaComponent.getConfiguration().createProducerProperties();
            String requiredAcks = StringUtils.trim(Objects.toString(producerProperties.get(ProducerConfig.ACKS_CONFIG), "all"));
            if (!Set.of("all", "-1", "1").contains(requiredAcks)) {
                throw new IllegalArgumentException("Kafka producer acks must require broker acknowledgement for replay");
            }

            Object maxRequestSize = producerProperties.get(ProducerConfig.MAX_REQUEST_SIZE_CONFIG);
            if (Integer.parseInt(Objects.toString(maxRequestSize)) < ReplayEventRecord.KAFKA_REQUEST_BYTES) {
                throw new IllegalArgumentException("Kafka producer max.request.size must be at least " + ReplayEventRecord.KAFKA_REQUEST_BYTES + " bytes for replay");
            }

            // Keep Camel from autowiring an endpoint-specific factory onto the shared component.
            if (Objects.isNull(kafkaComponent.getKafkaClientFactory())) {
                kafkaComponent.setKafkaClientFactory(new DefaultKafkaClientFactory());
            }
        });
    }

    @Bean
    public KafkaClientFactory deadLetterKafkaClientFactory() {
        return new PersistenceKafkaClientFactory();
    }

    @Bean
    public KafkaClientFactory deliveryAttemptKafkaClientFactory() {
        return new PersistenceKafkaClientFactory();
    }

    @Lazy
    @Bean(destroyMethod = "close")
    public RestService schemaRegistryRestService(Environment environment) {
        Map<String, Object> serdeProperties = Binder.get(environment).bind("camel.component.kafka.additional-properties", Bindable.mapOf(String.class, Object.class)).orElseGet(Map::of);
        String schemaRegistryUrl = (String) serdeProperties.get("schema.registry.url");
        RestService restService = new RestService(schemaRegistryUrl);
        restService.configure(serdeProperties);
        return restService;
    }

    @Bean
    public KafkaManualCommitFactory kafkaManualCommitFactory() {
        return DefaultKafkaManualSyncCommit::new;
    }

    @Bean
    public NewTopic webhookEventsTopic() {
        return this.newTopicWithDeleteCleanupPolicy(WebhookRoute.WEBHOOK_EVENT_TOPIC, Duration.ofDays(7));
    }

    @Bean
    public NewTopic persistDeliveryAttemptTopic() {
        return this.newTopicWithDeleteCleanupPolicy(WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC, Duration.ofDays(30));
    }

    @Bean
    public NewTopic webhookEventsRetry1mTopic() {
        return this.newTopicWithDeleteCleanupPolicy(WebhookRoute.WEBHOOK_EVENT_RETRY_1M_TOPIC, this.kafkaTopicProperties.retryRetention());
    }

    @Bean
    public NewTopic webhookEventsRetry10mTopic() {
        return this.newTopicWithDeleteCleanupPolicy(WebhookRoute.WEBHOOK_EVENT_RETRY_10M_TOPIC, this.kafkaTopicProperties.retryRetention());
    }

    @Bean
    public NewTopic webhookEventsRetry1hTopic() {
        return this.newTopicWithDeleteCleanupPolicy(WebhookRoute.WEBHOOK_EVENT_RETRY_1H_TOPIC, this.kafkaTopicProperties.retryRetention());
    }

    @Bean
    public NewTopic webhookEventsDeadLetterTopic() {
        Duration retention = this.kafkaTopicProperties.deadLetterRetention();
        long retentionMillis;
        try {
            retentionMillis = Math.addExact(retention.toMillis(), retention.getNano() % 1_000_000 == 0 ? 0L : 1L);
        } catch (ArithmeticException exception) {
            throw new IllegalArgumentException("Unsupported dead-letter retention for Cassandra TTL");
        }
        return this.newTopicWithDeleteCleanupPolicy(WebhookRoute.WEBHOOK_EVENT_DEAD_LETTER_TOPIC, retentionMillis);
    }

    private NewTopic newTopicWithDeleteCleanupPolicy(String topicName, Duration retention) {
        return this.newTopicWithDeleteCleanupPolicy(topicName, retention.toMillis());
    }

    private NewTopic newTopicWithDeleteCleanupPolicy(String topicName, long retentionMillis) {
        return TopicBuilder
                .name(topicName)
                .partitions(this.kafkaTopicProperties.defaultPartitions())
                .replicas(this.kafkaTopicProperties.replicationFactor())
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, Long.toString(retentionMillis))
                .build();
    }
}
