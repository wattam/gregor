package gregor.config;

import gregor.config.properties.KafkaTopicProperties;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.core.KafkaAdmin;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;

class KafkaConfigurationTests {

    @Test
    void registersEachTopicOnceWithDefaultAndCustomSettings() {
        assertTopics(new KafkaTopicProperties(12, 1, Duration.ofDays(7), Duration.ofDays(30)), 12, 1, "604800000", "2592000000");
        assertTopics(new KafkaTopicProperties(7, 2, Duration.ofHours(2), Duration.ofDays(3)), 7, 2, "7200000", "259200000");
        assertTopics(new KafkaTopicProperties(12, 1, Duration.ofNanos(3_600_000_000_001L), Duration.ofNanos(1_500_000L)), 12, 1, "3600000", "2");
    }

    private static void assertTopics(KafkaTopicProperties kafkaTopicProperties, int partitions, int replicas, String retryRetention, String deadLetterRetention) {
        Map<String, String> expectedRetentions = Map.of(
                "webhook-events", "604800000",
                "persist-delivery-attempt", "2592000000",
                "webhook-events-retry-1m", retryRetention,
                "webhook-events-retry-10m", retryRetention,
                "webhook-events-retry-1h", retryRetention,
                "webhook-events-dead-letter", deadLetterRetention
        );
        new ApplicationContextRunner()
                .withUserConfiguration(KafkaConfiguration.class)
                .withBean(KafkaTopicProperties.class, () -> kafkaTopicProperties)
                .run(context -> {
                    OfflineKafkaAdmin offlineKafkaAdmin = new OfflineKafkaAdmin();
                    offlineKafkaAdmin.setApplicationContext(context);
                    Collection<NewTopic> newTopics = offlineKafkaAdmin.newTopics();
                    Assertions.assertThat(newTopics).extracting(NewTopic::name).containsExactlyInAnyOrderElementsOf(expectedRetentions.keySet());
                    for (NewTopic newTopic : newTopics) {
                        Assertions.assertThat(newTopic.numPartitions()).as(newTopic.name()).isEqualTo(partitions);
                        Assertions.assertThat(newTopic.replicationFactor()).as(newTopic.name()).isEqualTo((short) replicas);
                        Assertions.assertThat(newTopic.configs()).containsEntry(TopicConfig.CLEANUP_POLICY_CONFIG, "delete").containsEntry(TopicConfig.RETENTION_MS_CONFIG, expectedRetentions.get(newTopic.name()));
                    }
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

    private static final class OfflineKafkaAdmin extends KafkaAdmin {

        private OfflineKafkaAdmin() {
            super(Map.of());
        }

        @Override
        @NullMarked
        public Collection<NewTopic> newTopics() {
            return super.newTopics();
        }
    }
}
