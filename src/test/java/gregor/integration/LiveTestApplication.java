package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import gregor.Application;
import gregor.config.properties.CassandraStoreProperties;
import gregor.repository.CassandraStore;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.jspecify.annotations.NonNull;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;

import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class LiveTestApplication {

    static ConfigurableApplicationContext start(String retention) {
        return start(retention, Clock.systemUTC(), UnaryOperator.identity());
    }

    static ConfigurableApplicationContext start(String retention, Clock clock, UnaryOperator<Object> decorateBean, String... overrides) {
        List<String> arguments = new ArrayList<>(List.of(
                "--spring.config.location=file:./src/main/resources/application.yaml",
                "--spring.kafka.admin.auto-create=false",
                "--spring.kafka.bootstrap-servers=" + KafkaTestRecords.brokers(),
                "--camel.component.kafka.brokers=" + KafkaTestRecords.brokers(),
                "--camel.main.auto-startup=false",
                "--camel.component.kafka.shutdown-timeout=1000",
                "--gregor.kafka.listener-concurrency=1",
                "--gregor.kafka.topics.dead-letter-retention=" + retention
        ));
        arguments.addAll(List.of(overrides));
        return new SpringApplicationBuilder(Application.class)
                .web(WebApplicationType.NONE)
                .initializers(applicationContext -> {
                    GenericApplicationContext genericApplicationContext = (GenericApplicationContext) applicationContext;
                    genericApplicationContext.registerBean("fixtureClock", Clock.class, () -> clock, beanDefinition -> beanDefinition.setPrimary(true));
                    genericApplicationContext.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
                        @Override
                        public Object postProcessAfterInitialization(@NonNull Object bean, @NonNull String name) {
                            return decorateBean.apply(bean);
                        }
                    });
                })
                .run(arguments.toArray(String[]::new));
    }

    static CassandraTestRows rows(ConfigurableApplicationContext applicationContext) {
        return new CassandraTestRows(applicationContext.getBean(CqlSession.class), applicationContext.getBean(CassandraStoreProperties.class), applicationContext.getBeanProvider(CassandraStore.class));
    }

    static CqlSession directSession() {
        String port = System.getenv().getOrDefault("CASSANDRA_PORT", "9042");
        String contactPoints = System.getenv().getOrDefault("CASSANDRA_CONTACT_POINTS", "localhost:" + port);
        List<InetSocketAddress> contactAddresses = new ArrayList<>();
        for (String contactPoint : contactPoints.split(",")) {
            URI address = URI.create("tcp://" + contactPoint.strip());
            int contactPort = address.getPort() < 0 ? 9042 : address.getPort();
            contactAddresses.add(new InetSocketAddress(address.getHost(), contactPort));
        }
        return CqlSession.builder().addContactPoints(contactAddresses).withLocalDatacenter("datacenter1").build();
    }
}
