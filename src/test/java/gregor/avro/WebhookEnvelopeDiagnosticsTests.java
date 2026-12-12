package gregor.avro;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.joran.JoranConfigurator;
import ch.qos.logback.core.ConsoleAppender;
import ch.qos.logback.core.joran.spi.JoranException;
import io.confluent.kafka.schemaregistry.client.rest.RestService;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

import java.net.URL;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class WebhookEnvelopeDiagnosticsTests {

    private static final List<Level> LEVELS = List.of(Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN, Level.ERROR);
    private static final String FIXTURE_MDC_KEY = "gregor.test.fixture";
    private static final String FIXTURE_MDC_VALUE = "fixture-value";

    private final LoggerContext loggerContext = new LoggerContext();

    @BeforeEach
    void configureLoggerContextFromTheDeclarativeConfiguration() throws JoranException {
        URL logbackSpringResource = Objects.requireNonNull(WebhookEnvelopeDiagnosticsTests.class.getClassLoader().getResource("logback-spring.xml"));
        JoranConfigurator joranConfigurator = new JoranConfigurator();
        joranConfigurator.setContext(this.loggerContext);
        joranConfigurator.doConfigure(logbackSpringResource);
        MDC.clear();
    }

    @AfterEach
    void stopLoggerContext() {
        this.loggerContext.stop();
        MDC.clear();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "org.apache.avro.Schema",
            "org.apache.avro.LogicalTypes",
            "org.apache.avro.SchemaCompatibility",
            "io.confluent.kafka.schemaregistry.client.rest.RestService",
            "io.confluent.kafka.serializers.KafkaAvroSerializerConfig"
    })
    void disablesEverySuppressedLoggerAtEveryLevelOnlyInsideTheScope(String loggerName) {
        Logger logger = this.traceLogger(loggerName);

        Assertions.assertThat(enabledLevels(logger)).containsExactlyElementsOf(LEVELS);
        List<Level> scopedEnabledLevels = WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> enabledLevels(logger));
        Assertions.assertThat(scopedEnabledLevels).isEmpty();
        Assertions.assertThat(enabledLevels(logger)).containsExactlyElementsOf(LEVELS);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "gregor.avro.WebhookEnvelopeDiagnosticsTests",
            "org.apache.avro.SchemaBuilder",
            "org.apache.avro",
            "io.confluent.kafka.schemaregistry",
            "io.confluent.kafka.serializersFixture",
            "io.confluent.kafka.streams.Fixture"
    })
    void keepsUnrelatedLoggersAtTheirConfiguredLevelsInsideTheScope(String loggerName) {
        Logger logger = this.traceLogger(loggerName);

        List<Level> scopedEnabledLevels = WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> enabledLevels(logger));
        Assertions.assertThat(scopedEnabledLevels).containsExactlyElementsOf(LEVELS);
    }

    @Test
    void keepsSuppressedLoggersAtTheirConfiguredLevelsOnOtherThreads() {
        Logger compatibilityLogger = this.traceLogger(SchemaCompatibility.class.getName());
        Logger registryLogger = this.traceLogger(RestService.class.getName());
        Logger schemaLogger = this.traceLogger(Schema.class.getName());
        try (ExecutorService executorService = Executors.newSingleThreadExecutor()) {
            WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> {
                Assertions.assertThat(compatibilityLogger.isDebugEnabled()).isFalse();
                Assertions.assertThat(schemaLogger.isWarnEnabled()).isFalse();
                Future<Boolean> unscopedSchemaWarnEnabled = executorService.submit(() -> schemaLogger.isWarnEnabled());
                Assertions.assertThat(unscopedSchemaWarnEnabled).succeedsWithin(5, TimeUnit.SECONDS).isEqualTo(true);
                Future<List<Level>> unscopedEnabledLevels = executorService.submit(() -> enabledLevels(compatibilityLogger));
                Assertions.assertThat(unscopedEnabledLevels).succeedsWithin(5, TimeUnit.SECONDS).isEqualTo(LEVELS);
                Future<Boolean> unscopedRegistryWarnEnabled = executorService.submit(() -> registryLogger.isWarnEnabled());
                Assertions.assertThat(unscopedRegistryWarnEnabled).succeedsWithin(5, TimeUnit.SECONDS).isEqualTo(true);
                return null;
            });
        }
    }

    @Test
    void keepsNestedScopesSuppressedUntilTheOutermostScopeExits() {
        Logger schemaLogger = this.traceLogger(Schema.class.getName());

        WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> {
            boolean nestedWarnEnabled = WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(schemaLogger::isWarnEnabled);
            Assertions.assertThat(nestedWarnEnabled).isFalse();
            Assertions.assertThat(schemaLogger.isWarnEnabled()).isFalse();
            Assertions.assertThatExceptionOfType(IllegalStateException.class).isThrownBy(() -> WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> {
                throw new IllegalStateException("nested failure");
            }));
            Assertions.assertThat(schemaLogger.isWarnEnabled()).isFalse();
            return null;
        });
        Assertions.assertThat(schemaLogger.isWarnEnabled()).isTrue();
    }

    @Test
    void restoresTheThreadMdcAfterANormalExit() {
        Logger schemaLogger = this.traceLogger(Schema.class.getName());
        MDC.put(FIXTURE_MDC_KEY, FIXTURE_MDC_VALUE);

        String scopedFixtureValue = WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> MDC.get(FIXTURE_MDC_KEY));

        Assertions.assertThat(scopedFixtureValue).isEqualTo(FIXTURE_MDC_VALUE);
        Assertions.assertThat(mdcEntries()).isEqualTo(Map.of(FIXTURE_MDC_KEY, FIXTURE_MDC_VALUE));
        Assertions.assertThat(schemaLogger.isWarnEnabled()).isTrue();
    }

    @Test
    void restoresTheThreadMdcAfterAnExceptionalExit() {
        Logger schemaLogger = this.traceLogger(Schema.class.getName());
        MDC.put(FIXTURE_MDC_KEY, FIXTURE_MDC_VALUE);

        Assertions.assertThatExceptionOfType(IllegalStateException.class).isThrownBy(() -> WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> {
            Assertions.assertThat(schemaLogger.isWarnEnabled()).isFalse();
            throw new IllegalStateException("scope failure");
        })).withMessage("scope failure");

        Assertions.assertThat(mdcEntries()).isEqualTo(Map.of(FIXTURE_MDC_KEY, FIXTURE_MDC_VALUE));
        Assertions.assertThat(schemaLogger.isWarnEnabled()).isTrue();
    }

    @Test
    void leavesAnEmptyThreadMdcEmptyAfterTheScope() {
        WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(() -> null);

        Assertions.assertThat(mdcEntries()).isEmpty();
    }

    @Test
    void springBootLoggingAppliesTheDeclarativeFilterTheConsolePatternAndTheConfiguredLevels() {
        try (ConfigurableApplicationContext _ = new SpringApplicationBuilder(EmptyApplication.class).web(WebApplicationType.NONE).run()) {
            LoggerContext bootLoggerContext = (LoggerContext) LoggerFactory.getILoggerFactory();
            ConsoleAppender<?> consoleAppender = (ConsoleAppender<?>) bootLoggerContext.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).getAppender("CONSOLE");
            Assertions.assertThat(((PatternLayoutEncoder) consoleAppender.getEncoder()).getPattern()).isEqualTo("[%p] %m%n%wEx");

            Assertions.assertThat(bootLoggerContext.getLogger("gregor.Fixture").isInfoEnabled()).isTrue();
            Assertions.assertThat(bootLoggerContext.getLogger("gregor.Fixture").isDebugEnabled()).isFalse();
            Assertions.assertThat(bootLoggerContext.getLogger("org.apache.kafka.Fixture").isInfoEnabled()).isFalse();
            Assertions.assertThat(bootLoggerContext.getLogger("org.apache.kafka.Fixture").isWarnEnabled()).isTrue();
            Assertions.assertThat(bootLoggerContext.getLogger("org.apache.camel.Fixture").isInfoEnabled()).isFalse();
            Assertions.assertThat(bootLoggerContext.getLogger("org.apache.camel.Fixture").isWarnEnabled()).isTrue();
            Assertions.assertThat(bootLoggerContext.getLogger("org.springframework.data.cassandra.Fixture").isErrorEnabled()).isFalse();
            Assertions.assertThat(bootLoggerContext.getLogger("com.github.benmanes.caffeine.cache.LocalAsyncCache").isWarnEnabled()).isFalse();
            Assertions.assertThat(bootLoggerContext.getLogger("com.github.benmanes.caffeine.cache.LocalAsyncCache").isErrorEnabled()).isTrue();

            Logger schemaLogger = bootLoggerContext.getLogger(Schema.class.getName());
            Assertions.assertThat(schemaLogger.isWarnEnabled()).isTrue();
            boolean scopedWarnEnabled = WebhookEnvelopeDiagnostics.withoutAvroSchemaLogging(schemaLogger::isWarnEnabled);
            Assertions.assertThat(scopedWarnEnabled).isFalse();
            Assertions.assertThat(schemaLogger.isWarnEnabled()).isTrue();
        }
    }

    private Logger traceLogger(String loggerName) {
        Logger logger = this.loggerContext.getLogger(loggerName);
        logger.setLevel(Level.TRACE);
        return logger;
    }

    private static List<Level> enabledLevels(Logger logger) {
        return LEVELS.stream().filter(logger::isEnabledFor).toList();
    }

    private static Map<String, String> mdcEntries() {
        return Objects.requireNonNullElseGet(MDC.getCopyOfContextMap(), Map::of);
    }

    static final class EmptyApplication {}
}
