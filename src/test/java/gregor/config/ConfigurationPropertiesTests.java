package gregor.config;

import gregor.config.properties.AutomaticDisablementProperties;
import gregor.config.properties.CassandraStoreProperties;
import gregor.config.properties.CircuitBreakerProperties;
import gregor.config.properties.KafkaConcurrencyProperties;
import gregor.config.properties.KafkaConsumerProperties;
import gregor.config.properties.KafkaTopicProperties;
import gregor.config.properties.LifecycleProperties;
import gregor.config.properties.WebhookProperties;
import gregor.service.AutomaticLifecyclePolicy;
import gregor.service.DeadLetterRetention;
import org.apache.commons.lang3.Strings;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.logging.LogLevel;
import org.springframework.boot.logging.LoggingSystem;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.validation.autoconfigure.ValidationAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.validation.FieldError;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

class ConfigurationPropertiesTests {

    private final ApplicationContextRunner applicationContextRunner = withProductionProperties(new ApplicationContextRunner());
    private final ApplicationContextRunner invalidPropertiesApplicationContextRunner = withProductionProperties(new ApplicationContextRunner(ExpectedStartupFailureContext::new));

    @Test
    void bindsProductionDefaults() {
        this.applicationContextRunner.run(assertableApplicationContext -> {
            Assertions.assertThat(assertableApplicationContext.getStartupFailure()).isNull();
            Assertions.assertThat(assertableApplicationContext.getBean(WebhookProperties.class).maximumAttempts()).isEqualTo(4);
            Assertions.assertThat(assertableApplicationContext.getBean(CircuitBreakerProperties.class)).isEqualTo(new CircuitBreakerProperties(5, Duration.ofHours(24), Duration.ofMinutes(1), 1, 1));
            Assertions.assertThat(assertableApplicationContext.getBean(AutomaticDisablementProperties.class)).isEqualTo(new AutomaticDisablementProperties(false, 20, Duration.ofHours(24)));
            Assertions.assertThat(assertableApplicationContext.getBean(LifecycleProperties.class).writesEnabled()).isFalse();
            KafkaConsumerProperties kafkaConsumerProperties = assertableApplicationContext.getBean(KafkaConsumerProperties.class);
            Assertions.assertThat(kafkaConsumerProperties.maxPollIntervalMs()).isEqualTo(4_500_000);
            Assertions.assertThat(kafkaConsumerProperties.maximumPermittedWait()).isEqualTo(Duration.ofMinutes(70));
            Assertions.assertThat(assertableApplicationContext.getEnvironment().getRequiredProperty("camel.component.kafka.connection-max-idle-ms", Integer.class)).isEqualTo(4_500_000);
            KafkaTopicProperties kafkaTopicProperties = assertableApplicationContext.getBean(KafkaTopicProperties.class);
            Assertions.assertThat(kafkaTopicProperties.retryRetention()).isEqualTo(Duration.ofDays(7));
            Assertions.assertThat(kafkaTopicProperties.deadLetterRetention()).isEqualTo(Duration.ofDays(30));
            Assertions.assertThat(assertableApplicationContext.getBean(CassandraStoreProperties.class).keyspace()).isEqualTo("gregor");
            Environment environment = assertableApplicationContext.getEnvironment();
            Assertions.assertThat(environment.getRequiredProperty("spring.cassandra.contact-points")).isEqualTo("localhost:9042");
            Assertions.assertThat(environment.getRequiredProperty("spring.cassandra.local-datacenter")).isEqualTo("datacenter1");
            Assertions.assertThat(environment.containsProperty("spring.cassandra.keyspace-name")).isFalse();
            assertKafkaBrokers(environment, "localhost:9092");
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.consumers-count", Integer.class)).isEqualTo(1);
            Assertions.assertThat(assertableApplicationContext.getBean(KafkaConcurrencyProperties.class)).isEqualTo(new KafkaConcurrencyProperties(1, 1, 1, 1, 1));
            Assertions.assertThat(assertableApplicationContext.getBean(Clock.class).getZone().normalized()).isEqualTo(ZoneOffset.UTC);
        });
    }

    @Test
    void requiresAllKafkaAcknowledgementsAndManualOffsetCommitsInProduction() {
        this.applicationContextRunner.run(assertableApplicationContext -> {
            Environment environment = assertableApplicationContext.getEnvironment();
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.request-required-acks")).isEqualTo("all");
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.auto-commit-enable", Boolean.class)).isFalse();
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.allow-manual-commit", Boolean.class)).isTrue();
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.break-on-first-error", Boolean.class)).isTrue();
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.auto-offset-reset")).isEqualTo("earliest");
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.max-poll-records", Integer.class)).isEqualTo(1);
        });
    }

    @Test
    void configuresConfluentNumericValueFraming() {
        this.applicationContextRunner.run(assertableApplicationContext -> {
            Map<String, String> serdeProperties = Binder.get(assertableApplicationContext.getEnvironment()).bind("camel.component.kafka.additional-properties", Bindable.mapOf(String.class, String.class)).get();
            Assertions.assertThat(serdeProperties).containsExactlyInAnyOrderEntriesOf(Map.of("schema.registry.url", "http://localhost:8081", "auto.register.schemas", "true", "use.latest.version", "false", "value.subject.name.strategy", "io.confluent.kafka.serializers.subject.TopicNameStrategy", "value.schema.id.serializer", "io.confluent.kafka.serializers.schema.id.PrefixSchemaIdSerializer"));
            Environment environment = assertableApplicationContext.getEnvironment();
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.value-serializer")).isEqualTo("gregor.avro.ConfluentAvroValueSerializer");
            Assertions.assertThat(environment.getRequiredProperty("camel.component.kafka.value-deserializer")).isEqualTo("org.apache.kafka.common.serialization.ByteArrayDeserializer");
        });
    }

    @Test
    void bindsEnvironmentOverrides() {
        this.applicationContextRunner.withInitializer(assertableApplicationContext -> addEnvironmentOverrides(assertableApplicationContext.getEnvironment(), Map.of("WEBHOOK_MAXIMUM_ATTEMPTS", "1", "KAFKA_MAX_POLL_INTERVAL_MS", "4200000", "KAFKA_PORT", "19092", "KAFKA_RETRY_TOPIC_RETENTION", "2h", "KAFKA_DEAD_LETTER_TOPIC_RETENTION", "3d", "CASSANDRA_KEYSPACE", "my_gregor", "CASSANDRA_PORT", "19042", "SCHEMA_REGISTRY_PORT", "18081"))).run(assertableApplicationContext -> {
            Assertions.assertThat(assertableApplicationContext.getStartupFailure()).isNull();
            Assertions.assertThat(assertableApplicationContext.getBean(WebhookProperties.class).maximumAttempts()).isEqualTo(1);
            KafkaConsumerProperties kafkaConsumerProperties = assertableApplicationContext.getBean(KafkaConsumerProperties.class);
            Assertions.assertThat(kafkaConsumerProperties.maxPollIntervalMs()).isEqualTo(4_200_000);
            Assertions.assertThat(kafkaConsumerProperties.maximumPermittedWait()).isEqualTo(Duration.ofMinutes(65));
            Assertions.assertThat(assertableApplicationContext.getEnvironment().getRequiredProperty("camel.component.kafka.connection-max-idle-ms", Integer.class)).isEqualTo(4_200_000);
            KafkaTopicProperties kafkaTopicProperties = assertableApplicationContext.getBean(KafkaTopicProperties.class);
            Assertions.assertThat(kafkaTopicProperties.retryRetention()).isEqualTo(Duration.ofHours(2));
            Assertions.assertThat(kafkaTopicProperties.deadLetterRetention()).isEqualTo(Duration.ofDays(3));
            Assertions.assertThat(assertableApplicationContext.getBean(CassandraStoreProperties.class).keyspace()).isEqualTo("my_gregor");
            Environment environment = assertableApplicationContext.getEnvironment();
            Assertions.assertThat(environment.getRequiredProperty("spring.cassandra.contact-points")).isEqualTo("localhost:19042");
            assertKafkaBrokers(environment, "localhost:19092");
            Map<String, String> serdeProperties = Binder.get(environment).bind("camel.component.kafka.additional-properties", Bindable.mapOf(String.class, String.class)).get();
            Assertions.assertThat(serdeProperties).containsEntry("schema.registry.url", "http://localhost:18081");
        });
    }

    @Test
    void bindsCircuitBreakerEnvironmentOverrides() {
        this.applicationContextRunner.withInitializer(context -> addEnvironmentOverrides(context.getEnvironment(), Map.of("WEBHOOK_CIRCUIT_BREAKER_FAILURE_THRESHOLD", "7", "WEBHOOK_CIRCUIT_BREAKER_FAILURE_WINDOW", "2h", "WEBHOOK_CIRCUIT_BREAKER_COOLDOWN", "30s", "WEBHOOK_CIRCUIT_BREAKER_HALF_OPEN_SUCCESS_THRESHOLD", "3", "WEBHOOK_CIRCUIT_BREAKER_HALF_OPEN_MAXIMUM_PROBES", "4"))).run(context -> Assertions.assertThat(context.getBean(CircuitBreakerProperties.class)).isEqualTo(new CircuitBreakerProperties(7, Duration.ofHours(2), Duration.ofSeconds(30), 3, 4)));
    }

    @ParameterizedTest
    @CsvSource({"1, 1ms, PT0.001S", "100, 24h, PT24H"})
    void acceptsCircuitBreakerSettingsAtTheirBounds(int count, String duration, Duration expectedDuration) {
        this.applicationContextRunner.withPropertyValues("gregor.webhook.circuit-breaker.failure-threshold=" + count, "gregor.webhook.circuit-breaker.failure-window=" + duration, "gregor.webhook.circuit-breaker.cooldown=" + duration, "gregor.webhook.circuit-breaker.half-open-success-threshold=" + count, "gregor.webhook.circuit-breaker.half-open-maximum-probes=" + count).run(context -> Assertions.assertThat(context.getBean(CircuitBreakerProperties.class)).isEqualTo(new CircuitBreakerProperties(count, expectedDuration, expectedDuration, count, count)));
    }

    @ParameterizedTest
    @CsvSource({"failure-threshold, 0, failureThreshold", "failure-threshold, 101, failureThreshold", "failure-window, 0ms, failureWindow", "failure-window, 86400001ms, failureWindow", "failure-window, PT0.0015S, failureWindowInWholeMilliseconds", "cooldown, 0ms, cooldown", "cooldown, 86400001ms, cooldown", "cooldown, PT0.0015S, cooldownInWholeMilliseconds", "half-open-success-threshold, 0, halfOpenSuccessThreshold", "half-open-success-threshold, 101, halfOpenSuccessThreshold", "half-open-success-threshold, 2, maximumProbesSufficient", "half-open-maximum-probes, 0, halfOpenMaximumProbes", "half-open-maximum-probes, 101, halfOpenMaximumProbes"})
    void rejectsInvalidCircuitBreakerSettings(String property, String value, String field) {
        this.invalidPropertiesApplicationContextRunner.withPropertyValues("gregor.webhook.circuit-breaker." + property + "=" + value).run(context -> assertInvalidField(context.getStartupFailure(), field));
    }

    @ParameterizedTest
    @CsvSource({"failure-threshold, failureThreshold", "failure-window, failureWindow", "cooldown, cooldown", "half-open-success-threshold, halfOpenSuccessThreshold", "half-open-maximum-probes, halfOpenMaximumProbes"})
    void requiresEveryCircuitBreakerSetting(String missingProperty, String field) {
        Map<String, String> settings = Map.of("failure-threshold", "5", "failure-window", "24h", "cooldown", "1m", "half-open-success-threshold", "1", "half-open-maximum-probes", "1");
        String[] properties = settings.entrySet().stream().filter(entry -> !Objects.equals(entry.getKey(), missingProperty)).map(entry -> "gregor.webhook.circuit-breaker." + entry.getKey() + "=" + entry.getValue()).toArray(String[]::new);
        new ApplicationContextRunner(ExpectedStartupFailureContext::new).withInitializer(context -> context.getEnvironment().getPropertySources().remove("systemEnvironment")).withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class, ValidationAutoConfiguration.class)).withUserConfiguration(CircuitBreakerPropertiesConfiguration.class).withPropertyValues(properties).run(context -> assertInvalidField(context.getStartupFailure(), field));
    }

    @ParameterizedTest
    @CsvSource({"true, true", "on, true", "yes, true", "1, true", "false, false", "off, false", "no, false", "0, false"})
    void bindsEveryBooleanFormOfTheLifecycleWritesOverride(String value, boolean writesEnabled) {
        this.applicationContextRunner.withInitializer(context -> addEnvironmentOverrides(context.getEnvironment(), Map.of("WEBHOOK_LIFECYCLE_WRITES_ENABLED", value))).run(context -> Assertions.assertThat(context.getBean(LifecycleProperties.class).writesEnabled()).isEqualTo(writesEnabled));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "nonsense"})
    void rejectsEmptyOrMalformedLifecycleWritesOverrides(String value) {
        this.withInvalidEnvironmentOverride("WEBHOOK_LIFECYCLE_WRITES_ENABLED", value).run(context -> Assertions.assertThat(context.getStartupFailure()).hasStackTraceContaining("gregor.webhook.lifecycle"));
    }

    @Test
    void bindsAutomaticDisablementEnvironmentOverrides() {
        this.applicationContextRunner.withInitializer(context -> addEnvironmentOverrides(context.getEnvironment(), Map.of("WEBHOOK_AUTOMATIC_DISABLEMENT_ENABLED", "true", "WEBHOOK_AUTOMATIC_DISABLEMENT_FAILURE_THRESHOLD", "7", "WEBHOOK_AUTOMATIC_DISABLEMENT_FAILURE_PERIOD", "2h"))).run(context -> Assertions.assertThat(context.getBean(AutomaticDisablementProperties.class)).isEqualTo(new AutomaticDisablementProperties(true, 7, Duration.ofHours(2))));
    }

    @ParameterizedTest
    @CsvSource({"1, 1ms, PT0.001S", "100, 30d, PT720H"})
    void acceptsAutomaticDisablementSettingsAtTheirBounds(int failureThreshold, String failurePeriod, Duration expectedFailurePeriod) {
        this.applicationContextRunner.withPropertyValues("gregor.webhook.automatic-disablement.failure-threshold=" + failureThreshold, "gregor.webhook.automatic-disablement.failure-period=" + failurePeriod).run(context -> Assertions.assertThat(context.getBean(AutomaticDisablementProperties.class)).isEqualTo(new AutomaticDisablementProperties(false, failureThreshold, expectedFailurePeriod)));
    }

    @ParameterizedTest
    @CsvSource({"failure-threshold, 0, failureThreshold", "failure-threshold, 101, failureThreshold", "failure-period, 0ms, failurePeriod", "failure-period, 2592000001ms, failurePeriod", "failure-period, PT0.0015S, failurePeriodInWholeMilliseconds"})
    void rejectsInvalidAutomaticDisablementSettingsWhetherOrNotTheFeatureIsEnabled(String property, String value, String field) {
        for (boolean enabled : new boolean[]{false, true}) {
            this.invalidPropertiesApplicationContextRunner.withPropertyValues("gregor.webhook.automatic-disablement.enabled=" + enabled, "gregor.webhook.automatic-disablement." + property + "=" + value).run(context -> assertInvalidField(context.getStartupFailure(), field));
        }
    }

    @ParameterizedTest
    @CsvSource({"failure-threshold=20, failurePeriod", "failure-period=24h, failureThreshold"})
    void requiresBothAutomaticDisablementLimits(String presentSetting, String missingField) {
        new ApplicationContextRunner(ExpectedStartupFailureContext::new).withInitializer(context -> context.getEnvironment().getPropertySources().remove("systemEnvironment")).withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class, ValidationAutoConfiguration.class)).withUserConfiguration(AutomaticDisablementPropertiesConfiguration.class).withPropertyValues("gregor.webhook.automatic-disablement." + presentSetting).run(context -> assertInvalidField(context.getStartupFailure(), missingField));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "nonsense"})
    void rejectsEmptyOrMalformedAutomaticDisablementOverrides(String value) {
        this.withInvalidEnvironmentOverride("WEBHOOK_AUTOMATIC_DISABLEMENT_ENABLED", value).run(context -> Assertions.assertThat(context.getStartupFailure()).hasStackTraceContaining("gregor.webhook.automatic-disablement"));
    }

    // Lifecycle writes stay at their default, which is off.
    @ParameterizedTest
    @CsvSource({"true, 30, 30", "true, 31, 30", "false, 20, 30"})
    void startsWhenTheAutomaticThresholdCoversTheBreakerThresholdOrTheFeatureIsOff(boolean enabled, int automaticFailureThreshold, int breakerFailureThreshold) {
        this.applicationContextRunner.withUserConfiguration(AutomaticLifecyclePolicy.class).withPropertyValues(thresholds(enabled, automaticFailureThreshold, breakerFailureThreshold)).run(context -> {
            Assertions.assertThat(context).hasNotFailed();
            Assertions.assertThat(context.getBean(LifecycleProperties.class).writesEnabled()).isFalse();
            Assertions.assertThat(context.getBean(AutomaticLifecyclePolicy.class).isEnabled()).isEqualTo(enabled);
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {20, 29})
    void rejectsAnEnabledAutomaticThresholdBelowTheBreakerThreshold(int automaticFailureThreshold) {
        this.invalidPropertiesApplicationContextRunner.withUserConfiguration(AutomaticLifecyclePolicy.class).withPropertyValues(thresholds(true, automaticFailureThreshold, 30)).run(context -> Assertions.assertThat(context.getStartupFailure()).hasRootCauseMessage("Automatic disablement failure-threshold must be at least the circuit breaker failure-threshold"));
    }

    private static String[] thresholds(boolean enabled, int automaticFailureThreshold, int breakerFailureThreshold) {
        return new String[]{"gregor.webhook.automatic-disablement.enabled=" + enabled, "gregor.webhook.automatic-disablement.failure-threshold=" + automaticFailureThreshold, "gregor.webhook.circuit-breaker.failure-threshold=" + breakerFailureThreshold};
    }

    @Test
    void usesExplicitKafkaBootstrapServersInsteadOfThePortFallback() {
        this.applicationContextRunner.withInitializer(context -> addEnvironmentOverrides(context.getEnvironment(), Map.of("KAFKA_BOOTSTRAP_SERVERS", "broker-a.invalid:19092,broker-b.invalid:19093", "KAFKA_PORT", "29092"))).run(context -> assertKafkaBrokers(context.getEnvironment(), "broker-a.invalid:19092", "broker-b.invalid:19093"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"KAFKA_SOURCE_CONCURRENCY", "KAFKA_RETRY_CONCURRENCY", "KAFKA_DELIVERY_ATTEMPT_CONCURRENCY", "KAFKA_DEAD_LETTER_CONCURRENCY"})
    void rejectsKafkaConsumerCountsWithEndpointOptions(String propertyName) {
        this.withInvalidEnvironmentOverride(propertyName, "1&maxPollRecords=10").run(context -> Assertions.assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(NumberFormatException.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "0", "-1"})
    void rejectsEmptyAndNonPositiveKafkaConsumerCounts(String count) {
        this.withInvalidEnvironmentOverride("KAFKA_RETRY_CONCURRENCY", count).run(context -> assertInvalidField(context.getStartupFailure(), "retryConcurrency"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "0", "-1"})
    void rejectsTheInvalidSharedCountEvenWhenAllRoleCountsOverrideIt(String count) {
        this.withInvalidEnvironmentOverride("KAFKA_LISTENER_CONCURRENCY", count).withPropertyValues("gregor.kafka.source-concurrency=2", "gregor.kafka.retry-concurrency=3", "gregor.kafka.delivery-attempt-concurrency=4", "gregor.kafka.dead-letter-concurrency=5").run(context -> assertInvalidField(context.getStartupFailure(), "listenerConcurrency"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"listener-concurrency", "source-concurrency", "retry-concurrency", "delivery-attempt-concurrency", "dead-letter-concurrency"})
    void rejectsFractionalKafkaConsumerCountsFromYaml(String countProperty) throws IOException {
        String propertyName = "gregor.kafka." + countProperty;
        ByteArrayResource yamlResource = new ByteArrayResource((propertyName + ": 1.5").getBytes(StandardCharsets.UTF_8));
        PropertySource<?> propertySource = new YamlPropertySourceLoader().load("fractional-count", yamlResource).getFirst();
        this.invalidPropertiesApplicationContextRunner.withInitializer(context -> context.getEnvironment().getPropertySources().addFirst(propertySource)).run(context -> Assertions.assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(NumberFormatException.class).hasStackTraceContaining(propertyName));
    }

    @Test
    void acceptsTheMinimumKafkaMaxPollInterval() {
        this.applicationContextRunner.withPropertyValues("camel.component.kafka.max-poll-interval-ms=3900001").run(assertableApplicationContext -> {
            Assertions.assertThat(assertableApplicationContext.getStartupFailure()).isNull();
            KafkaConsumerProperties kafkaConsumerProperties = assertableApplicationContext.getBean(KafkaConsumerProperties.class);
            Assertions.assertThat(kafkaConsumerProperties.maxPollIntervalMs()).isEqualTo(3_900_001);
            Assertions.assertThat(kafkaConsumerProperties.maximumPermittedWait()).isEqualTo(Duration.ofMillis(3_600_001));
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "3900000"})
    void rejectsNullAndValuesBelowTheMinimumKafkaMaxPollInterval(String maxPollInterval) {
        this.invalidPropertiesApplicationContextRunner.withPropertyValues("camel.component.kafka.max-poll-interval-ms=" + maxPollInterval).run(context -> assertInvalidField(context.getStartupFailure(), "maxPollIntervalMs"));
    }

    @Test
    void documentsEveryCamelPropertyUsedInProduction() throws IOException {
        Set<String> documentedPropertyNames = new HashSet<>();
        Path metadataPath = Path.of("src/main/resources/META-INF/additional-spring-configuration-metadata.json");
        JsonNode metadataJsonNode = new ObjectMapper().readTree(Files.readString(metadataPath));
        metadataJsonNode.get("properties").forEach(propertyJsonNode -> documentedPropertyNames.add(propertyJsonNode.get("name").asString()));
        List<String> configuredPropertyNames = new YamlPropertySourceLoader().load("production", new FileSystemResource("src/main/resources/application.yaml")).stream().flatMap(propertySource -> Arrays.stream(((EnumerablePropertySource<?>) propertySource).getPropertyNames())).filter(name -> Strings.CS.startsWith(name, "camel.")).map(name -> name.replaceFirst("\\.?\\[.*", "")).distinct().toList();

        Assertions.assertThat(documentedPropertyNames).containsAll(configuredPropertyNames);
    }

    @ParameterizedTest
    @CsvSource({"receiver-url, receiverUrl", "signing-secret, signingSecret", "connection-timeout, connectionTimeout", "response-timeout, responseTimeout", "receiver-timestamp-tolerance, receiverTimestampTolerance"})
    void requiresWebhookSettingsEvenWithoutClientBeans(String missingProperty, String field) {
        Map<String, String> settings = Map.of("receiver-url", "http://localhost:1/hooks", "signing-secret", "whsec_Z3JlZ29yLWxvY2FsLWRldmVsb3BtZW50LXNlY3JldA==", "connection-timeout", "2s", "response-timeout", "5s", "receiver-timestamp-tolerance", "5m", "maximum-attempts", "4");
        String[] properties = settings.entrySet().stream().filter(entry -> !Objects.equals(entry.getKey(), missingProperty)).map(entry -> "gregor.webhook." + entry.getKey() + "=" + entry.getValue()).toArray(String[]::new);
        new ApplicationContextRunner(ExpectedStartupFailureContext::new).withInitializer(context -> context.getEnvironment().getPropertySources().remove("systemEnvironment")).withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class, ValidationAutoConfiguration.class)).withUserConfiguration(WebhookPropertiesConfiguration.class).withPropertyValues(properties).run(context -> assertInvalidField(context.getStartupFailure(), field));
    }

    @ParameterizedTest
    @CsvSource({"signing-secret, '   ', signingSecret", "connection-timeout, 0s, connectionTimeout", "connection-timeout, -1ns, connectionTimeout", "receiver-timestamp-tolerance, -1ns, receiverTimestampTolerance"})
    void rejectsInvalidWebhookSettingsDuringBinding(String property, String value, String field) {
        this.invalidPropertiesApplicationContextRunner.withPropertyValues("gregor.webhook." + property + "=" + value).run(context -> assertInvalidField(context.getStartupFailure(), field));
    }

    @Test
    void acceptsZeroToleranceAndResponseTimeoutWithPositiveConnectionTimeout() {
        this.applicationContextRunner.withPropertyValues("gregor.webhook.receiver-timestamp-tolerance=0s", "gregor.webhook.response-timeout=0s", "gregor.webhook.connection-timeout=1ns").run(context -> {
            WebhookProperties webhookProperties = context.getBean(WebhookProperties.class);
            Assertions.assertThat(webhookProperties.receiverTimestampTolerance()).isEqualTo(Duration.ZERO);
            Assertions.assertThat(webhookProperties.responseTimeout()).isEqualTo(Duration.ZERO);
            Assertions.assertThat(webhookProperties.connectionTimeout()).isEqualTo(Duration.ofNanos(1));
        });
    }

    @Test
    void bootMapperIgnoresUnknownFieldsAndOmitsOnlyEmptyProperties() {
        this.applicationContextRunner.withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class)).withUserConfiguration(JacksonConfiguration.class).run(context -> {
            Assertions.assertThat(context).hasSingleBean(ObjectMapper.class);
            ObjectMapper objectMapper = context.getBean(ObjectMapper.class);
            String input = """
                                   {"unknown":1,"empty":"","items":["","kept"],"values":{"empty":""}}
                                   """;
            MapperFixture mapperFixture = objectMapper.readValue(input, MapperFixture.class);
            Assertions.assertThat(mapperFixture).isEqualTo(new MapperFixture("", List.of("", "kept"), Map.of("empty", "")));
            Assertions.assertThat(objectMapper.readTree(objectMapper.writeValueAsBytes(mapperFixture))).isEqualTo(objectMapper.readTree("""
                            {"items":["","kept"],"values":{"empty":""}}
                            """));
        });
    }

    private record MapperFixture(String empty, List<String> items, Map<String, String> values) {}

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4})
    void acceptsMaximumAttemptsFromOneThroughFour(int maximumAttempts) {
        this.applicationContextRunner.withPropertyValues("gregor.webhook.maximum-attempts=" + maximumAttempts).run(context -> {
            Assertions.assertThat(context).hasNotFailed();
            Assertions.assertThat(context.getBean(WebhookProperties.class).maximumAttempts()).isEqualTo(maximumAttempts);
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 5})
    void rejectsMaximumAttemptsOutsideOneThroughFour(int maximumAttempts) {
        this.invalidPropertiesApplicationContextRunner.withPropertyValues("gregor.webhook.maximum-attempts=" + maximumAttempts).run(context -> assertInvalidField(context.getStartupFailure(), "maximumAttempts"));
    }

    @ParameterizedTest
    @CsvSource({"1ms, 1000000", "PT0.0015S, 1500000"})
    void acceptsDeadLetterRetentionAtAndAboveOneMillisecond(String retention, long expectedNanoseconds) {
        this.applicationContextRunner.withPropertyValues("gregor.kafka.topics.retry-retention=3600001ms", "gregor.kafka.topics.dead-letter-retention=" + retention).run(assertableApplicationContext -> {
            Assertions.assertThat(assertableApplicationContext.getStartupFailure()).isNull();
            KafkaTopicProperties kafkaTopicProperties = assertableApplicationContext.getBean(KafkaTopicProperties.class);
            Assertions.assertThat(kafkaTopicProperties.retryRetention()).isEqualTo(Duration.ofMillis(3_600_001L));
            Assertions.assertThat(kafkaTopicProperties.deadLetterRetention()).isEqualTo(Duration.ofNanos(expectedNanoseconds));
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1ms", "0ms", "1h"})
    void rejectsRetryRetentionAtOrBelowOneHour(String retryRetention) {
        this.invalidPropertiesApplicationContextRunner.withPropertyValues("gregor.kafka.topics.retry-retention=" + retryRetention).run(context -> assertInvalidField(context.getStartupFailure(), "retryRetention"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1ns", "0ns", "999999ns"})
    void rejectsDeadLetterRetentionBelowOneMillisecond(String deadLetterRetention) {
        this.withInvalidEnvironmentOverride("KAFKA_DEAD_LETTER_TOPIC_RETENTION", deadLetterRetention).run(context -> assertInvalidField(context.getStartupFailure(), "deadLetterRetention"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "nonsense", "1fortnight"})
    void rejectsEmptyOrMalformedDeadLetterRetentionOverrides(String deadLetterRetention) {
        this.withInvalidEnvironmentOverride("KAFKA_DEAD_LETTER_TOPIC_RETENTION", deadLetterRetention).run(assertableApplicationContext -> Assertions.assertThat(assertableApplicationContext.getStartupFailure()).hasStackTraceContaining("gregor.kafka.topics"));
    }

    @Test
    void rejectsMissingEffectiveDeadLetterRetention() {
        new ApplicationContextRunner(ExpectedStartupFailureContext::new).withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class, ValidationAutoConfiguration.class)).withUserConfiguration(KafkaTopicPropertiesConfiguration.class).withPropertyValues("gregor.kafka.topics.default-partitions=12", "gregor.kafka.topics.replication-factor=1", "gregor.kafka.topics.retry-retention=7d").run(context -> assertInvalidField(context.getStartupFailure(), "deadLetterRetention"));
    }

    @Test
    void rejectsUnsupportedRetentionEagerlyWithoutPersistenceRoutes() {
        this.withInvalidEnvironmentOverride("KAFKA_DEAD_LETTER_TOPIC_RETENTION", "630720000s").run(assertableApplicationContext -> Assertions.assertThat(assertableApplicationContext.getStartupFailure()).hasRootCauseMessage("Unsupported dead-letter retention for Cassandra TTL"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "A", "1gregor", "test.keyspace", "test-keyspace", "a123456789012345678901234567890123456789012345678901"})
    void rejectsInvalidCassandraKeyspaces(String keyspace) {
        this.withInvalidEnvironmentOverride("CASSANDRA_KEYSPACE", keyspace).run(context -> assertInvalidField(context.getStartupFailure(), "keyspace"));
    }

    private static void assertInvalidField(Throwable startupFailure, String field) {
        Assertions.assertThat(startupFailure).rootCause().isInstanceOfSatisfying(BindValidationException.class, bindValidationException -> Assertions.assertThat(bindValidationException.getValidationErrors().getAllErrors()).filteredOn(FieldError.class::isInstance).extracting(error -> ((FieldError) error).getField()).contains(field));
    }

    private static void assertKafkaBrokers(Environment environment, String... expectedBrokers) {
        Assertions.assertThat(Binder.get(environment).bind("spring.kafka.bootstrap-servers", Bindable.listOf(String.class)).get()).containsExactly(expectedBrokers);
    }

    private static ApplicationContextRunner withProductionProperties(ApplicationContextRunner applicationContextRunner) {
        return applicationContextRunner.withInitializer(context -> context.getEnvironment().getPropertySources().remove("systemEnvironment")).withInitializer(new ConfigDataApplicationContextInitializer()).withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class, ValidationAutoConfiguration.class)).withUserConfiguration(PropertiesConfiguration.class, TimeConfiguration.class, DeadLetterRetention.class).withPropertyValues("spring.config.location=classpath:/application.yaml");
    }

    private ApplicationContextRunner withInvalidEnvironmentOverride(String name, String value) {
        return this.invalidPropertiesApplicationContextRunner.withInitializer(context -> addEnvironmentOverrides(context.getEnvironment(), Map.of(name, value)));
    }

    private static void addEnvironmentOverrides(ConfigurableEnvironment configurableEnvironment, Map<String, Object> environmentOverrides) {
        configurableEnvironment.getPropertySources().addFirst(new SystemEnvironmentPropertySource("test-systemEnvironment", environmentOverrides));
    }

    private static final class ExpectedStartupFailureContext extends AnnotationConfigApplicationContext {

        private ExpectedStartupFailureContext() {
            // Spring logs refresh failures under the concrete context class name.
            LoggingSystem.get(ExpectedStartupFailureContext.class.getClassLoader()).setLogLevel(ExpectedStartupFailureContext.class.getName(), LogLevel.ERROR);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(WebhookProperties.class)
    private static class WebhookPropertiesConfiguration {}

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(CircuitBreakerProperties.class)
    private static class CircuitBreakerPropertiesConfiguration {}

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(AutomaticDisablementProperties.class)
    private static class AutomaticDisablementPropertiesConfiguration {}

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(KafkaTopicProperties.class)
    private static class KafkaTopicPropertiesConfiguration {}

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({WebhookProperties.class, CircuitBreakerProperties.class, AutomaticDisablementProperties.class, KafkaConcurrencyProperties.class, KafkaConsumerProperties.class, KafkaTopicProperties.class, LifecycleProperties.class, CassandraStoreProperties.class})
    private static class PropertiesConfiguration {}
}
