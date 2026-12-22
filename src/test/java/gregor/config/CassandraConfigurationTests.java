package gregor.config;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import com.datastax.oss.driver.api.core.cql.Row;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.config.properties.CassandraStoreProperties;
import gregor.config.properties.KafkaTopicProperties;
import gregor.dto.DeliveryKey;
import gregor.dto.DeliveryOutcome;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeliveryAttempt;
import gregor.entity.DeliveryAttemptKey;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthState;
import gregor.repository.CassandraStore;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.DeliveryAttemptRepository;
import gregor.repository.EndpointHealthRepository;
import gregor.repository.ReplayCommandRepository;
import gregor.service.DeadLetterRetention;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.cassandra.autoconfigure.CassandraAutoConfiguration;
import org.springframework.boot.cassandra.autoconfigure.health.CassandraHealthContributorAutoConfiguration;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.NestedExceptionUtils;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

class CassandraConfigurationTests {

    private static final Instant NOW = Instant.parse("2026-01-01T12:00:00.123Z");

    private final ApplicationContextRunner applicationContextRunner = new ApplicationContextRunner()
            .withUserConfiguration(CassandraConfiguration.class, CassandraRepositoryConfiguration.class, DeliveryAttemptRepository.class, DeadLetterOccurrenceRepository.class)
            .withBean(CassandraStoreProperties.class, () -> new CassandraStoreProperties("test_store"))
            .withBean(Clock.class, () -> Clock.fixed(NOW, ZoneOffset.UTC))
            .withBean(KafkaTopicProperties.class, () -> new KafkaTopicProperties(12, 1, Duration.ofDays(7), Duration.ofDays(30)))
            .withBean(DeadLetterRetention.class);

    @Test
    void restoresInterruptionAndRedactsPendingCommandReadFailures() {
        this.applicationContextRunner.withUserConfiguration(ReplayCommandRepository.class).run(context -> {
            ReplayCommandRepository replayCommandRepository = context.getBean(ReplayCommandRepository.class);
            Row row = Mockito.mock(Row.class);
            Mockito.when(row.isNull("row_kind")).thenThrow(new IllegalStateException("private driver detail", new InterruptedException()));
            try {
                assertSafeFailure(() -> replayCommandRepository.readPending(row), "Invalid pending replay command");
                Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
            } finally {
                Thread.interrupted();
            }
        });
    }

    @Test
    void restoresInterruptionAndReportsHealthStorageFailuresWithoutDriverDetails() {
        ObjectProvider<CassandraStore> cassandraStores = Mockito.mock();
        IllegalStateException exception = new IllegalStateException("private driver detail", new InterruptedException());
        exception.addSuppressed(new IllegalStateException("private bound value"));
        Mockito.when(cassandraStores.getObject()).thenThrow(exception);
        EndpointHealthRepository endpointHealthRepository = new EndpointHealthRepository(cassandraStores);
        EndpointHealth endpointHealth = EndpointHealthFixtures.health(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, 2L, EndpointHealthState.HEALTHY, EndpointHealthFixtures.FIRST_ATTEMPTED_AT, 0, 1, EndpointHealthFixtures.signals("S"));
        try {
            assertSafeFailure(() -> endpointHealthRepository.findByKey(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY), "Endpoint health persistence not confirmed");
            Assertions.assertThat(Thread.interrupted()).isTrue();
            Assertions.assertThat(endpointHealthRepository.insertIfAbsent(endpointHealth)).isFalse();
            Assertions.assertThat(Thread.interrupted()).isTrue();
            Assertions.assertThat(endpointHealthRepository.replace(endpointHealth, 1L)).isFalse();
            Assertions.assertThat(Thread.interrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void productionConfigurationKeepsTheBootSessionLazy() {
        this.withBootCassandra().run(context -> {
            Assertions.assertThat(context).hasNotFailed().hasSingleBean(CqlSession.class).doesNotHaveBean("cassandraHealthContributor");
            Assertions.assertThat(context).hasSingleBean(DeliveryAttemptRepository.class).hasSingleBean(DeadLetterOccurrenceRepository.class);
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
            Assertions.assertThat(driverExecutionProfile.getString(DefaultDriverOption.REQUEST_CONSISTENCY)).isEqualTo("LOCAL_QUORUM");
            Assertions.assertThat(driverExecutionProfile.getString(DefaultDriverOption.REQUEST_SERIAL_CONSISTENCY)).isEqualTo("LOCAL_SERIAL");
            Assertions.assertThat(driverExecutionProfile.getBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE)).isFalse();
            Map<String, LogLevel> logLevels = Binder.get(context.getEnvironment()).bind("logging.level", Bindable.mapOf(String.class, LogLevel.class)).get();
            Assertions.assertThat(logLevels).containsEntry("org.springframework.data.cassandra", LogLevel.OFF);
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
    void shortCircuitsNullInvalidAndExpiredInputsWithoutAcquiringTheSession() {
        AtomicInteger connectionAttempts = new AtomicInteger();
        this.applicationContextRunner
                .withBean(
                        CqlSession.class,
                        () -> {
                            connectionAttempts.incrementAndGet();
                            throw new AssertionError("No Cassandra session needed");
                        },
                        beanDefinition -> beanDefinition.setLazyInit(true)
                )
                .run(context -> {
                    Assertions.assertThat(context).hasNotFailed();
                    DeliveryAttemptRepository deliveryAttemptRepository = context.getBean(DeliveryAttemptRepository.class);
                    DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = context.getBean(DeadLetterOccurrenceRepository.class);
                    assertIllegalArgument(() -> deliveryAttemptRepository.insertIfAbsent(null), "Entity must not be null");
                    assertIllegalArgument(() -> deadLetterOccurrenceRepository.insertIfAbsent(null), "Entity must not be null");
                    assertIllegalArgument(() -> deadLetterOccurrenceRepository.findById(null), "The given id must not be null");

                    UUID eventId = UUID.randomUUID();
                    UUID attemptId = UUID.randomUUID();
                    UUID tenantId = UUID.randomUUID();
                    UUID endpointId = UUID.randomUUID();
                    DeliveryKey deliveryKey = new DeliveryKey(tenantId, eventId, endpointId);
                    DeliveryAttemptKey deliveryAttemptKey = new DeliveryAttemptKey(tenantId, eventId, endpointId, 0, 3);
                    List<DeliveryAttempt> malformedAttempts = List.of(
                            new DeliveryAttempt(null, attemptId, "test", DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(new DeliveryAttemptKey(tenantId, null, endpointId, 0, 3), attemptId, "test", DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(deliveryAttemptKey, null, "test", DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(new DeliveryAttemptKey(null, eventId, endpointId, 0, 3), attemptId, "test", DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(new DeliveryAttemptKey(tenantId, eventId, null, 0, 3), attemptId, "test", DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(deliveryAttemptKey, attemptId, null, DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(deliveryAttemptKey, attemptId, "test", null, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(deliveryAttemptKey, attemptId, "test", DeliveryOutcome.SUCCEEDED, null, 4L, null, Map.of(), 0, 0, false),
                            new DeliveryAttempt(deliveryAttemptKey, attemptId, "test", DeliveryOutcome.SUCCEEDED, null, 4L, NOW, null, 0, 0, false)
                    );
                    for (DeliveryAttempt malformedAttempt : malformedAttempts) {
                        assertIllegalArgument(() -> deliveryAttemptRepository.insertIfAbsent(malformedAttempt), "Invalid delivery attempt candidate");
                    }
                    UUID occurrenceId = new DeadLetterOccurrenceIds().create(eventId);
                    UUID wrongBucketId = new UUID(occurrenceId.getMostSignificantBits() ^ (1L << 32), occurrenceId.getLeastSignificantBits());
                    StoredWebhookEnvelope storedWebhookEnvelope = new StoredWebhookEnvelope(17, new byte[]{1});
                    List<DeadLetterOccurrence> malformedOccurrences = List.of(
                            new DeadLetterOccurrence(eventId, deliveryKey, 0, storedWebhookEnvelope, 4, 180, true, NOW.minusSeconds(30), NOW),
                            new DeadLetterOccurrence(wrongBucketId, deliveryKey, 0, storedWebhookEnvelope, 4, 180, true, NOW, NOW.plusSeconds(1)),
                            new DeadLetterOccurrence(occurrenceId, deliveryKey, -1, storedWebhookEnvelope, 4, 180, false, NOW, NOW.plusSeconds(1)),
                            new DeadLetterOccurrence(occurrenceId, deliveryKey, 0, storedWebhookEnvelope, 4, 180, true, null, NOW.plusSeconds(1))
                    );
                    for (DeadLetterOccurrence malformedOccurrence : malformedOccurrences) {
                        assertIllegalArgument(() -> deadLetterOccurrenceRepository.insertIfAbsent(malformedOccurrence), "Invalid dead-letter occurrence candidate");
                    }
                    for (Instant expiresAt : List.of(NOW, NOW.minusNanos(1))) {
                        DeadLetterOccurrence expired = new DeadLetterOccurrence(occurrenceId, deliveryKey, 0, storedWebhookEnvelope, 4, 180, true, NOW.minusSeconds(30), expiresAt);
                        deadLetterOccurrenceRepository.insertIfAbsent(expired);
                    }
                    Assertions.assertThat(connectionAttempts.get()).isZero();
                });
    }

    @Test
    void redactsUnavailableDatabaseFailuresFromApplicationRepositoryOperations() {
        this.applicationContextRunner
                .withBean(
                        CqlSession.class,
                        () -> {
                            DriverTimeoutException exception = new DriverTimeoutException("private connection detail");
                            exception.addSuppressed(new IllegalStateException("private suppressed detail"));
                            throw exception;
                        },
                        beanDefinition -> beanDefinition.setLazyInit(true)
                )
                .run(context -> {
                    Assertions.assertThat(context).hasNotFailed();
                    DeliveryAttemptRepository deliveryAttemptRepository = context.getBean(DeliveryAttemptRepository.class);
                    DeadLetterOccurrenceRepository deadLetterOccurrenceRepository = context.getBean(DeadLetterOccurrenceRepository.class);
                    UUID eventId = UUID.randomUUID();
                    UUID occurrenceId = new DeadLetterOccurrenceIds().create(eventId);
                    DeliveryKey deliveryKey = new DeliveryKey(UUID.randomUUID(), eventId, UUID.randomUUID());
                    DeliveryAttemptKey deliveryAttemptKey = new DeliveryAttemptKey(deliveryKey.tenantId(), eventId, deliveryKey.endpointId(), 0, 3);
                    DeliveryAttempt deliveryAttempt = new DeliveryAttempt(deliveryAttemptKey, UUID.randomUUID(), "private audit value", DeliveryOutcome.SUCCEEDED, 200, 4L, NOW, Map.of(), 0, 0, false);
                    DeadLetterOccurrence occurrence = new DeadLetterOccurrence(occurrenceId, deliveryKey, 0, new StoredWebhookEnvelope(17, new byte[]{1}), 4, 180, true, NOW, NOW.plusSeconds(30));
                    assertSafeFailure(() -> deliveryAttemptRepository.insertIfAbsent(deliveryAttempt), "Delivery attempt persistence not confirmed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.insertIfAbsent(occurrence), "Dead-letter occurrence persistence not confirmed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.findById(occurrenceId), "Dead-letter occurrence lookup failed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.findByDeliveryKeyAndReplayCount(deliveryKey, 0), "Dead-letter occurrence lookup failed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.findLatestByDeliveryKey(deliveryKey), "Dead-letter occurrence lookup failed");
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

    private static void assertIllegalArgument(Runnable call, String message) {
        Assertions.assertThatIllegalArgumentException()
                .isThrownBy(call::run)
                .withMessage(message)
                .withNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }

    private static void assertSafeFailure(Runnable call, String message) {
        Assertions.assertThatThrownBy(call::run)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage(message)
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }

    private static void assertSafeInitializationFailure(Throwable failure) {
        Assertions.assertThat(failure).isNotNull();
        Assertions.assertThat(ExceptionUtils.getStackTrace(failure)).doesNotContain("private connection detail", "private bound database detail");
        Throwable cause = NestedExceptionUtils.getMostSpecificCause(failure);
        Assertions.assertThat(cause).hasMessage("Cassandra store initialization failed").hasNoCause();
        Assertions.assertThat(cause.getSuppressed()).isEmpty();
    }
}
