package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import gregor.Application;
import gregor.config.properties.CassandraStoreProperties;
import gregor.repository.CassandraStore;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.commons.lang3.Strings;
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

    private static final String CASSANDRA_DRIVER_CONFIG = "cassandra-integration";

    static ConfigurableApplicationContext start(String retention) {
        return start(retention, Clock.systemUTC(), UnaryOperator.identity());
    }

    static ConfigurableApplicationContext start(String retention, Clock clock, UnaryOperator<Object> decorateBean, String... overrides) {
        List<String> arguments = new ArrayList<>(List.of(
                "--camel.main.auto-startup=false",
                "--camel.component.kafka.shutdown-timeout=1000",
                "--gregor.kafka.listener-concurrency=1",
                "--gregor.kafka.topics.dead-letter-retention=" + retention,
                "--spring.cassandra.config=classpath:" + CASSANDRA_DRIVER_CONFIG + ".conf"
        ));
        List<String> overrideArguments = List.of(overrides);
        if (overrideArguments.stream().noneMatch(argument -> Strings.CS.startsWith(argument, "--spring.kafka.admin.auto-create="))) {
            arguments.add("--spring.kafka.admin.auto-create=false");
        }
        arguments.addAll(overrideArguments);
        return new SpringApplicationBuilder(Application.class)
                .web(WebApplicationType.NONE)
                .initializers(
                        new KafkaFixtureBrokerInitializer(),
                        applicationContext -> {
                            GenericApplicationContext genericApplicationContext = (GenericApplicationContext) applicationContext;
                            genericApplicationContext.registerBean("fixtureClock", Clock.class, () -> clock, beanDefinition -> beanDefinition.setPrimary(true));
                            genericApplicationContext.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
                                @Override
                                public Object postProcessAfterInitialization(@NonNull Object bean, @NonNull String name) {
                                    return decorateBean.apply(bean);
                                }
                            });
                        }
                )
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
        return CqlSession.builder().addContactPoints(contactAddresses).withLocalDatacenter("datacenter1").withConfigLoader(DriverConfigLoader.fromClasspath(CASSANDRA_DRIVER_CONFIG)).build();
    }
}
