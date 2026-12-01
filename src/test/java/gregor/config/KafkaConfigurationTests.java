package gregor.config;

import gregor.config.properties.KafkaTopicProperties;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.time.Duration;
import java.util.Map;

class KafkaConfigurationTests {

    @Test
    void appliesNondefaultTopicSettings() {
        KafkaTopicProperties kafkaTopicProperties = new KafkaTopicProperties(7, 2, Duration.ofHours(2), Duration.ofDays(3));
        Map<NewTopic, String> expectedRetentions = getExpectedRetentions(kafkaTopicProperties);

        expectedRetentions.forEach((newTopic, retention) -> {
            Assertions.assertThat(newTopic.numPartitions()).as("%s partitions", newTopic.name()).isEqualTo(7);
            Assertions.assertThat(newTopic.replicationFactor()).as("%s replicas", newTopic.name()).isEqualTo((short) 2);
            Assertions.assertThat(newTopic.configs()).as("%s retention", newTopic.name()).containsEntry(TopicConfig.RETENTION_MS_CONFIG, retention);
        });
    }

    @Test
    void defersRegistryClientAndSeparatesPersistenceFactories() {
        new ApplicationContextRunner()
                .withUserConfiguration(KafkaConfiguration.class)
                .withBean(KafkaTopicProperties.class, () -> new KafkaTopicProperties(12, 1, Duration.ofDays(7), Duration.ofDays(30)))
                .run(assertableApplicationContext -> {
                    Assertions.assertThat(assertableApplicationContext.getStartupFailure()).isNull();
                    String[] readerNames = assertableApplicationContext.getBeanNamesForType(RestService.class);
                    Assertions.assertThat(readerNames).hasSize(1);
                    Assertions.assertThat(assertableApplicationContext.getBeanFactory().containsSingleton(readerNames[0])).isFalse();
                    Assertions.assertThat(assertableApplicationContext.getBean("deadLetterKafkaClientFactory", KafkaClientFactory.class))
                            .isNotSameAs(assertableApplicationContext.getBean("deliveryAttemptKafkaClientFactory", KafkaClientFactory.class));
                });
    }

    @Test
    void roundsOnlyDeadLetterKafkaRetentionUpToMilliseconds() {
        KafkaConfiguration kafkaConfiguration = new KafkaConfiguration(new KafkaTopicProperties(12, 1, Duration.ofNanos(3_600_000_000_001L), Duration.ofNanos(1_500_000L)));
        Assertions.assertThat(kafkaConfiguration.webhookEventsDeadLetterTopic().configs()).containsEntry(TopicConfig.RETENTION_MS_CONFIG, "2");
        Assertions.assertThat(kafkaConfiguration.webhookEventsRetry1mTopic().configs()).containsEntry(TopicConfig.RETENTION_MS_CONFIG, "3600000");
    }

    private static @NonNull Map<NewTopic, String> getExpectedRetentions(KafkaTopicProperties kafkaTopicProperties) {
        KafkaConfiguration kafkaConfiguration = new KafkaConfiguration(kafkaTopicProperties);
        return Map.of(
                kafkaConfiguration.webhookEventsTopic(), "604800000",
                kafkaConfiguration.persistDeliveryAttemptTopic(), "2592000000",
                kafkaConfiguration.webhookEventsRetry1mTopic(), "7200000",
                kafkaConfiguration.webhookEventsRetry10mTopic(), "7200000",
                kafkaConfiguration.webhookEventsRetry1hTopic(), "7200000",
                kafkaConfiguration.webhookEventsDeadLetterTopic(), "259200000"
        );
    }
}
