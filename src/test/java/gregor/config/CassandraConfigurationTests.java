package gregor.config;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.api.core.config.DriverConfigLoader;
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.config.properties.CassandraStoreProperties;
import gregor.config.properties.KafkaTopicProperties;
import gregor.dto.DeliveryOutcome;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeadLetterOccurrenceKey;
import gregor.entity.DeliveryAttempt;
import gregor.repository.CassandraStore;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.DeliveryAttemptRepository;
import gregor.service.DeadLetterRetention;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.cassandra.autoconfigure.CassandraAutoConfiguration;
import org.springframework.boot.cassandra.autoconfigure.health.CassandraHealthContributorAutoConfiguration;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.data.cassandra.repository.CassandraRepository;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

class CassandraConfigurationTests {

    private static final Instant NOW = Instant.parse("2026-01-01T12:00:00.123Z");

    private final ApplicationContextRunner applicationContextRunner = new ApplicationContextRunner()
            .withUserConfiguration(CassandraConfiguration.class, CassandraRepositoryConfiguration.class)
            .withBean(CassandraStoreProperties.class, () -> new CassandraStoreProperties("test_store"))
            .withBean(Clock.class, () -> Clock.fixed(NOW, ZoneOffset.UTC))
            .withBean(KafkaTopicProperties.class, () -> new KafkaTopicProperties(12, 1, Duration.ofDays(7), Duration.ofDays(30)))
            .withBean(DeadLetterRetention.class);

    @Test
    void productionConfigurationKeepsTheBootSessionLazy() {
        this.withBootCassandra().run(context -> {
            Assertions.assertThat(context).hasNotFailed().hasSingleBean(CqlSession.class).doesNotHaveBean("cassandraHealthContributor");
            Assertions.assertThat(context.getBeansOfType(CassandraRepository.class).values()).containsExactlyInAnyOrder(context.getBean(DeliveryAttemptRepository.class), context.getBean(DeadLetterOccurrenceRepository.class));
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
    void shortCircuitsNullEmptyInvalidAndExpiredInputsWithoutAcquiringTheSession() {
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
                    assertEmptyAndNullWrites(deliveryAttemptRepository, DeliveryAttempt.class);
                    assertEmptyAndNullWrites(deadLetterOccurrenceRepository, DeadLetterOccurrence.class);
                    assertIllegalArgument(() -> deliveryAttemptRepository.insertIfAbsent(null), "Entity must not be null");
                    assertIllegalArgument(() -> deadLetterOccurrenceRepository.insertIfAbsent(null), "Entity must not be null");
                    assertIllegalArgument(() -> deadLetterOccurrenceRepository.findById((UUID) null), "The given id must not be null");

                    UUID eventId = UUID.randomUUID();
                    UUID attemptId = UUID.randomUUID();
                    UUID tenantId = UUID.randomUUID();
                    UUID endpointId = UUID.randomUUID();
                    List<DeliveryAttempt> malformedAttempts = List.of(
                            new DeliveryAttempt(null, attemptId, tenantId, endpointId, "test", DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(attemptId, null, tenantId, endpointId, "test", 3, DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(null, eventId, tenantId, endpointId, "test", 3, DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(attemptId, eventId, null, endpointId, "test", 3, DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(attemptId, eventId, tenantId, null, "test", 3, DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(attemptId, eventId, tenantId, endpointId, null, 3, DeliveryOutcome.SUCCEEDED, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(attemptId, eventId, tenantId, endpointId, "test", 3, null, null, 4L, NOW, Map.of(), 0, 0, false),
                            new DeliveryAttempt(attemptId, eventId, tenantId, endpointId, "test", 3, DeliveryOutcome.SUCCEEDED, null, 4L, null, Map.of(), 0, 0, false),
                            new DeliveryAttempt(attemptId, eventId, tenantId, endpointId, "test", 3, DeliveryOutcome.SUCCEEDED, null, 4L, NOW, null, 0, 0, false)
                    );
                    for (DeliveryAttempt malformedAttempt : malformedAttempts) {
                        assertIllegalArgument(() -> deliveryAttemptRepository.save(malformedAttempt), "Invalid delivery attempt candidate");
                    }
                    DeadLetterOccurrence invalidExpired = new DeadLetterOccurrence(eventId, eventId, 0, new StoredWebhookEnvelope(17, new byte[]{1}), NOW.minusSeconds(30), NOW, false);
                    assertIllegalArgument(() -> deadLetterOccurrenceRepository.insertIfAbsent(invalidExpired), "Invalid dead-letter occurrence candidate");

                    UUID occurrenceId = new DeadLetterOccurrenceIds().create(eventId);
                    int bucket = DeadLetterOccurrenceIds.bucketForEvent(eventId);
                    List<DeadLetterOccurrenceKey> invalidKeys = List.of(
                            new DeadLetterOccurrenceKey(bucket ^ 1, (byte) 0, eventId, 0),
                            new DeadLetterOccurrenceKey(bucket, (byte) 0, eventId, -1),
                            new DeadLetterOccurrenceKey(bucket, (byte) 1, eventId, 0)
                    );
                    for (DeadLetterOccurrenceKey key : invalidKeys) {
                        DeadLetterOccurrence malformed = new DeadLetterOccurrence(key, occurrenceId, null, null, 17, ByteBuffer.wrap(new byte[]{1}), NOW, NOW.getEpochSecond(), NOW.getNano(), false);
                        assertIllegalArgument(() -> deadLetterOccurrenceRepository.insert(malformed), "Invalid dead-letter occurrence candidate");
                    }
                    assertMalformedOccurrenceCandidates(deadLetterOccurrenceRepository, eventId, occurrenceId, bucket);
                    for (Instant expiresAt : List.of(NOW, NOW.minusNanos(1))) {
                        DeadLetterOccurrence expired = new DeadLetterOccurrence(occurrenceId, eventId, 0, new StoredWebhookEnvelope(17, new byte[]{1}), NOW.minusSeconds(30), expiresAt, false);
                        deadLetterOccurrenceRepository.insertIfAbsent(expired);
                        assertSafeFailure(() -> deadLetterOccurrenceRepository.save(expired), "Dead-letter occurrence expired");
                        assertSafeFailure(() -> deadLetterOccurrenceRepository.insert(expired), "Dead-letter occurrence expired");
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
                    DeliveryAttempt deliveryAttempt = new DeliveryAttempt(UUID.randomUUID(), eventId, UUID.randomUUID(), UUID.randomUUID(), "private audit value", 3, DeliveryOutcome.SUCCEEDED, 200, 4L, NOW, Map.of(), 0, 0, false);
                    DeadLetterOccurrence occurrence = new DeadLetterOccurrence(occurrenceId, eventId, 0, new StoredWebhookEnvelope(17, new byte[]{1}), NOW, NOW.plusSeconds(30), false);
                    assertSafeFailure(() -> deliveryAttemptRepository.save(deliveryAttempt), "Delivery attempt persistence not confirmed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.insert(occurrence), "Dead-letter occurrence persistence not confirmed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.findById(occurrenceId), "Dead-letter occurrence lookup failed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.findByEventIdAndReplayCount(eventId, 0), "Dead-letter occurrence lookup failed");
                    assertSafeFailure(() -> deadLetterOccurrenceRepository.findFirstByEventIdOrderByReplayCountDesc(eventId), "Dead-letter occurrence lookup failed");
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

    @SuppressWarnings("ConstantValue")
    private static <T> void assertEmptyAndNullWrites(CassandraRepository<T, ?> cassandraRepository, Class<T> entityType) {
        T nullEntity = entityType.cast(null);
        List<T> nullItems = Collections.singletonList(null);
        Assertions.assertThat(cassandraRepository.saveAll(List.of())).isEmpty();
        Assertions.assertThat(cassandraRepository.insert(List.of())).isEmpty();
        assertIllegalArgument(() -> cassandraRepository.save(nullEntity), "Entity must not be null");
        assertIllegalArgument(() -> cassandraRepository.insert(nullEntity), "Entity must not be null");
        assertIllegalArgument(() -> cassandraRepository.saveAll(null), "The given Iterable of entities must not be null");
        assertIllegalArgument(() -> cassandraRepository.insert((Iterable<T>) null), "The given Iterable of entities must not be null");
        assertIllegalArgument(() -> cassandraRepository.saveAll(nullItems), "Entity must not be null");
        assertIllegalArgument(() -> cassandraRepository.insert(nullItems), "Entity must not be null");
    }

    private static void assertMalformedOccurrenceCandidates(DeadLetterOccurrenceRepository repository, UUID eventId, UUID occurrenceId, int bucket) {
        DeadLetterOccurrenceKey key = new DeadLetterOccurrenceKey(bucket, (byte) 0, eventId, 0);
        ByteBuffer datumBytes = ByteBuffer.wrap(new byte[]{1});
        long epochSecond = NOW.getEpochSecond();
        int nano = NOW.getNano();
        UUID wrongBucketId = new UUID(occurrenceId.getMostSignificantBits() ^ (1L << 32), occurrenceId.getLeastSignificantBits());
        for (DeadLetterOccurrence candidate : List.of(
                new DeadLetterOccurrence(null, occurrenceId, null, null, 17, datumBytes, NOW, epochSecond, nano, false),
                new DeadLetterOccurrence(key, wrongBucketId, null, null, 17, datumBytes, NOW, epochSecond, nano, false),
                new DeadLetterOccurrence(key, occurrenceId, null, null, 17, datumBytes, null, epochSecond, nano, false),
                new DeadLetterOccurrence(key, occurrenceId, null, null, 17, datumBytes, NOW, null, nano, false),
                new DeadLetterOccurrence(key, occurrenceId, null, null, 17, datumBytes, NOW, epochSecond, null, false),
                new DeadLetterOccurrence(key, occurrenceId, null, null, 17, datumBytes, NOW, epochSecond, 1_000_000_000, false),
                new DeadLetterOccurrence(key, occurrenceId, null, null, 17, null, NOW, epochSecond, nano, false),
                new DeadLetterOccurrence(key, occurrenceId, null, null, 0, datumBytes, NOW, epochSecond, nano, false)
        )) {
            assertIllegalArgument(() -> repository.insertIfAbsent(candidate), "Invalid dead-letter occurrence candidate");
        }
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
