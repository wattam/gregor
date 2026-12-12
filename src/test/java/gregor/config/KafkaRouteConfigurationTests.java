package gregor.config;

import org.apache.camel.CamelContext;
import org.apache.camel.Route;
import org.apache.camel.ServiceStatus;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.camel.component.kafka.KafkaEndpoint;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.test.context.ContextConfiguration;

import java.util.List;

@OfflineKafkaTest
@ContextConfiguration(initializers = KafkaRouteConfigurationTests.WithoutSystemOverrides.class)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        args = """
               --spring.application.json={
                   "spring.kafka.bootstrap-servers":["broker-a.invalid:19092","broker-b.invalid:19093"],
                   "spring.kafka.admin.auto-create":true,
                   "camel.component.kafka.brokers":"broker-c.invalid:19094",
                   "camel.main.auto-startup":true,
                   "camel.component.kafka.lazy-start-producer":false
               }
               """,
        properties = {"spring.config.location=classpath:/application.yaml", "KAFKA_LISTENER_CONCURRENCY=2", "KAFKA_SOURCE_CONCURRENCY=3", "KAFKA_DELIVERY_ATTEMPT_CONCURRENCY=4", "KAFKA_DEAD_LETTER_CONCURRENCY=5"}
)
class KafkaRouteConfigurationTests {

    @Autowired
    private CamelContext camelContext;
    @Autowired
    private KafkaAdmin kafkaAdmin;
    @Autowired
    private Environment environment;

    @Test
    void keepsKafkaOfflineWhileApplyingSharedAndRoleSpecificConsumerCounts() {
        Assertions.assertThat(this.environment.getRequiredProperty("spring.kafka.admin.auto-create", Boolean.class)).isFalse();
        Assertions.assertThat(this.kafkaAdmin.getConfigurationProperties()).containsEntry(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, List.of("localhost:1"));
        Assertions.assertThat(this.camelContext.getComponent("kafka", KafkaComponent.class).getKafkaClientFactory()).isExactlyInstanceOf(DefaultKafkaClientFactory.class);
        Assertions.assertThat(this.camelContext.getRouteController().getRouteStatus("replay-command-relay")).isEqualTo(ServiceStatus.Stopped);

        List<Route> kafkaRoutes = this.camelContext.getRoutes().stream().filter(route -> route.getEndpoint() instanceof KafkaEndpoint).toList();
        Assertions.assertThat(kafkaRoutes).allSatisfy(route -> {
            Assertions.assertThat(this.camelContext.getRouteController().getRouteStatus(route.getRouteId())).isEqualTo(ServiceStatus.Stopped);
            KafkaEndpoint kafkaEndpoint = (KafkaEndpoint) route.getEndpoint();
            Assertions.assertThat(kafkaEndpoint.getConfiguration().getBrokers()).isEqualTo("localhost:1");
            Assertions.assertThat(kafkaEndpoint.isLazyStartProducer()).isTrue();
            Assertions.assertThat(kafkaEndpoint.getConfiguration().getMaxPollRecords()).isEqualTo(1);
            String topic = kafkaEndpoint.getConfiguration().getTopic();
            Assertions.assertThat(route.getRouteId()).isEqualTo("kafka:" + topic + "?groupId=" + topic);
            Assertions.assertThat(kafkaEndpoint.getConfiguration().getGroupId()).isEqualTo(kafkaEndpoint.getConfiguration().getTopic());
        });

        List<KafkaEndpoint> kafkaEndpoints = kafkaRoutes.stream().map(Route::getEndpoint).map(KafkaEndpoint.class::cast).toList();
        Assertions.assertThat(kafkaEndpoints)
                .extracting(kafkaEndpoint -> kafkaEndpoint.getConfiguration().getTopic(), kafkaEndpoint -> kafkaEndpoint.getConfiguration().getConsumersCount())
                .containsExactlyInAnyOrder(
                        Assertions.tuple("webhook-events", 3),
                        Assertions.tuple("webhook-events-retry-1m", 2),
                        Assertions.tuple("webhook-events-retry-10m", 2),
                        Assertions.tuple("webhook-events-retry-1h", 2),
                        Assertions.tuple("persist-delivery-attempt", 4),
                        Assertions.tuple("webhook-events-dead-letter", 5)
                );
    }

    static final class WithoutSystemOverrides implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext applicationContext) {
            // Exercise the retry fallback without inheriting KAFKA_RETRY_CONCURRENCY.
            applicationContext.getEnvironment().getPropertySources().remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
            applicationContext.getEnvironment().getPropertySources().remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        }
    }
}
