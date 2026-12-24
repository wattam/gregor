package gregor.integration;

import org.jspecify.annotations.NonNull;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;

final class LiveInfrastructureInitializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    @Override
    public void initialize(@NonNull ConfigurableApplicationContext applicationContext) {
        String brokers = KafkaTestRecords.brokers();
        TestPropertyValues.of(
                "spring.kafka.bootstrap-servers=" + brokers,
                "camel.component.kafka.brokers=" + brokers,
                // A stopping consumer finishes its current poll and fetch first.
                "camel.component.kafka.poll-timeout-ms=100",
                "camel.component.kafka.fetch-wait-max-ms=50",
                "spring.cassandra.config=classpath:" + LiveTestApplication.CASSANDRA_DRIVER_CONFIG + ".conf"
        ).applyTo(applicationContext);
    }
}
