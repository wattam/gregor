package gregor.integration;

import org.jspecify.annotations.NonNull;
import org.springframework.boot.test.util.TestPropertyValues;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;

final class KafkaFixtureBrokerInitializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    @Override
    public void initialize(@NonNull ConfigurableApplicationContext applicationContext) {
        String brokers = KafkaTestRecords.brokers();
        TestPropertyValues.of("spring.kafka.bootstrap-servers=" + brokers, "camel.component.kafka.brokers=" + brokers).applyTo(applicationContext);
    }
}
