package gregor.config;

import gregor.Application;
import org.apache.camel.CamelContext;
import org.apache.camel.component.kafka.KafkaEndpoint;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.mock.env.MockEnvironment;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

class KafkaBrokerConfigurationTests {

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = "broker-c.invalid:19094")
    void sharesTheIndexedSpringBrokerListUnlessCamelOverridesIt(String camelBrokers) {
        List<String> arguments = new ArrayList<>(List.of("--spring.config.location=classpath:/kafka-indexed-brokers.yaml"));
        if (Objects.nonNull(camelBrokers)) {
            arguments.add("--camel.component.kafka.brokers=" + camelBrokers);
        }
        try (ConfigurableApplicationContext applicationContext = new SpringApplicationBuilder(Application.class).web(WebApplicationType.NONE).environment(new MockEnvironment()).run(arguments.toArray(String[]::new))) {
            Assertions.assertThat(applicationContext.getEnvironment().containsProperty("spring.kafka.bootstrap-servers")).isFalse();
            KafkaAdmin kafkaAdmin = applicationContext.getBean(KafkaAdmin.class);
            CamelContext camelContext = applicationContext.getBean(CamelContext.class);
            KafkaEndpoint sourceKafkaEndpoint = (KafkaEndpoint) camelContext.getRoute("kafka:webhook-events?groupId=webhook-events").getEndpoint();
            KafkaEndpoint producerKafkaEndpoint = camelContext.getEndpoint("kafka:webhook-events", KafkaEndpoint.class);

            Assertions.assertThat(kafkaAdmin.getConfigurationProperties()).containsEntry(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, List.of("broker-a.invalid:19092", "broker-b.invalid:19093"));
            String expectedCamelBrokers = Objects.requireNonNullElse(camelBrokers, "broker-a.invalid:19092,broker-b.invalid:19093");
            Assertions.assertThat(sourceKafkaEndpoint.getConfiguration().getBrokers()).isEqualTo(expectedCamelBrokers);
            Assertions.assertThat(producerKafkaEndpoint.getConfiguration().getBrokers()).isEqualTo(expectedCamelBrokers);
        }
    }
}
