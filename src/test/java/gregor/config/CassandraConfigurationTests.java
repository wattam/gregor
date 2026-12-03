package gregor.config;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import gregor.config.properties.CassandraStoreProperties;
import gregor.repository.CassandraStore;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.cassandra.autoconfigure.CassandraAutoConfiguration;
import org.springframework.boot.cassandra.autoconfigure.health.CassandraHealthContributorAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.NestedExceptionUtils;

import java.util.concurrent.atomic.AtomicInteger;

class CassandraConfigurationTests {

    private final ApplicationContextRunner applicationContextRunner = new ApplicationContextRunner()
            .withUserConfiguration(CassandraConfiguration.class)
            .withBean(CassandraStoreProperties.class, () -> new CassandraStoreProperties("test_store"));

    @Test
    void productionConfigurationKeepsTheBootSessionLazy() {
        this.withBootCassandra().run(context -> {
            Assertions.assertThat(context).hasNotFailed().hasSingleBean(CqlSession.class).doesNotHaveBean("cassandraHealthContributor");
            String sessionBeanName = context.getBeanNamesForType(CqlSession.class)[0];
            Assertions.assertThat(context.getBeanFactory().containsSingleton(sessionBeanName)).isFalse();
            Assertions.assertThat(context.getBeanFactory().containsSingleton("cassandraStore")).isFalse();
        });
    }

    @Test
    void customizesBootDriverToAvoidRawDiagnosticsAndImplicitWriteRetries() {
        this.withBootCassandra().run(context -> {
            Assertions.assertThat(context).hasNotFailed();
            DriverExecutionProfile driverExecutionProfile = context.getBean(DriverConfigLoader.class).getInitialConfig().getDefaultProfile();
            Assertions.assertThat(driverExecutionProfile.getStringList(DefaultDriverOption.REQUEST_TRACKER_CLASSES)).isEmpty();
            Assertions.assertThat(driverExecutionProfile.getBoolean(DefaultDriverOption.REQUEST_LOG_WARNINGS)).isFalse();
            Assertions.assertThat(driverExecutionProfile.getString(DefaultDriverOption.RETRY_POLICY_CLASS)).endsWith("FallthroughRetryPolicy");
            Assertions.assertThat(driverExecutionProfile.getString(DefaultDriverOption.SPECULATIVE_EXECUTION_POLICY_CLASS)).endsWith("NoSpeculativeExecutionPolicy");
        });
    }

    @Test
    void defersSessionCreationAndRedactsConnectionFailureOnFirstAccess() {
        AtomicInteger connectionAttempts = new AtomicInteger();
        this.applicationContextRunner
                .withBean(
                        CqlSession.class,
                        () -> {
                            connectionAttempts.incrementAndGet();
                            throw new DriverTimeoutException("private connection detail");
                        },
                        beanDefinition -> beanDefinition.setLazyInit(true)
                )
                .run(context -> {
                    Assertions.assertThat(context.getStartupFailure()).isNull();
                    Assertions.assertThat(connectionAttempts.get()).isZero();
                    assertSafeInitializationFailure(Assertions.catchThrowable(() -> context.getBean(CassandraStore.class)));
                    Assertions.assertThat(connectionAttempts.get()).isEqualTo(1);
                });
    }

    @Test
    void defersCqlAndRedactsInitializationFailureOnFirstAccess() {
        CqlSession cqlSession = Mockito.mock(
                CqlSession.class,
                invocation -> switch (invocation.getMethod().getName()) {
                    case "execute", "prepare" -> throw new DriverTimeoutException("private bound database detail");
                    default -> Mockito.RETURNS_DEFAULTS.answer(invocation);
                }
        );

        this.applicationContextRunner
                .withBean(CqlSession.class, () -> cqlSession)
                .run(context -> {
                    Assertions.assertThat(context.getStartupFailure()).isNull();
                    Mockito.verifyNoInteractions(cqlSession);
                    assertSafeInitializationFailure(Assertions.catchThrowable(() -> context.getBean(CassandraStore.class)));
                });
    }

    private ApplicationContextRunner withBootCassandra() {
        return this.applicationContextRunner
                .withInitializer(context -> context.getEnvironment().getPropertySources().remove("systemEnvironment"))
                .withInitializer(new ConfigDataApplicationContextInitializer())
                .withPropertyValues("spring.config.location=classpath:/application.yaml", "spring.cassandra.contact-points=localhost:1")
                .withConfiguration(AutoConfigurations.of(CassandraAutoConfiguration.class, CassandraHealthContributorAutoConfiguration.class));
    }

    private static void assertSafeInitializationFailure(Throwable failure) {
        Assertions.assertThat(failure).isNotNull();
        Assertions.assertThat(ExceptionUtils.getStackTrace(failure)).doesNotContain("private connection detail", "private bound database detail");
        Throwable cause = NestedExceptionUtils.getMostSpecificCause(failure);
        Assertions.assertThat(cause).hasMessage("Cassandra store initialization failed").hasNoCause();
        Assertions.assertThat(cause.getSuppressed()).isEmpty();
    }
}
