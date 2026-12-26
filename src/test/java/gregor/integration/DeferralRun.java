package gregor.integration;

import gregor.avro.WebhookEvent;
import gregor.dto.DeliveryKey;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.route.WebhookRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaClientFactory;
import org.apache.camel.spi.RouteController;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.Assertions;
import org.mockito.Mockito;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

// Runs the application with a controlled clock, an isolated keyspace, and private consumer groups.
final class DeferralRun implements AutoCloseable {

    static final Instant DECIDED_AT = Instant.parse("2026-01-01T12:00:00Z");

    private final String groupPrefix = "it-deferral-" + UUID.randomUUID() + "-";
    final AtomicReference<Instant> currentInstantReference = new AtomicReference<>(DECIDED_AT);
    final WebhookTestReceiver webhookTestReceiver;
    private final ReplayTestStore replayTestStore;
    private final AdminClient adminClient;
    private final KafkaProducer<String, Object> kafkaProducer;
    private final Clock clock = Mockito.mock(Clock.class);
    private final UnaryOperator<Object> decorateBean;
    private final KafkaClientFactory kafkaClientFactory;
    private final String[] applicationArguments;
    private final Set<String> initializedGroupIds = ConcurrentHashMap.newKeySet();
    private final Map<TopicPartition, Long> initialOffsets;
    LiveReplayApplication application;
    private RouteController routeController;

    DeferralRun(int httpStatus, int maximumAttempts, String... overrides) throws Exception {
        this(httpStatus, maximumAttempts, UnaryOperator.identity(), new DefaultKafkaClientFactory(), overrides);
    }

    DeferralRun(int httpStatus, int maximumAttempts, UnaryOperator<Object> decorateBean, KafkaClientFactory kafkaClientFactory, String... overrides) throws Exception {
        try {
            this.replayTestStore = new ReplayTestStore();
            this.webhookTestReceiver = WebhookTestReceiver.start(httpStatus);
            this.adminClient = KafkaTestRecords.adminClient();
            this.kafkaProducer = KafkaTestRecords.confluentProducer();
            Mockito.when(this.clock.instant()).thenAnswer(_ -> this.currentInstantReference.get());
            this.decorateBean = decorateBean;
            this.kafkaClientFactory = kafkaClientFactory;
            this.applicationArguments = Stream.concat(Stream.of(this.replayTestStore.option(), "--spring.kafka.admin.auto-create=true", "--gregor.webhook.maximum-attempts=" + maximumAttempts, "--gregor.webhook.receiver-url=" + this.webhookTestReceiver.uri()), Stream.of(overrides)).toArray(String[]::new);
            this.application = this.createApplication();
            this.initialOffsets = KafkaTestRecords.endOffsets(this.adminClient, DeadLetterTestRecords.APPLICATION_TOPICS.toArray(String[]::new));
            this.startDeliveryRoutes();
        } catch (Throwable throwable) {
            // The caller never receives this instance, so it cannot close what is already open.
            try {
                this.close();
            } catch (RuntimeException closeRuntimeException) {
                throwable.addSuppressed(closeRuntimeException);
            }
            throw throwable;
        }
    }

    // Replaces the application context and keeps the keyspace, clock, receiver, and committed offsets. Meters start again at zero.
    void restart() throws Exception {
        this.application.close();
        this.application = this.createApplication();
        this.startDeliveryRoutes();
    }

    private LiveReplayApplication createApplication() {
        return new LiveReplayApplication("30d", this.clock, this.decorateBean, this.applicationArguments);
    }

    private void startDeliveryRoutes() throws Exception {
        CamelContext camelContext = this.application.get(CamelContext.class);
        KafkaTestRecords.isolateConsumerGroups(camelContext, this.groupPrefix, this.initialOffsets, this.kafkaClientFactory, this.initializedGroupIds);
        this.routeController = camelContext.getRouteController();
        for (String routeId : List.of(WebhookRoute.WEBHOOK_DELIVERY_RESULT_DIRECT, WebhookRoute.WEBHOOK_DELIVERY_ATTEMPT_DIRECT, WebhookRoute.WEBHOOK_RETRY_ELIGIBILITY_DIRECT)) {
            this.routeController.startRoute(routeId);
        }
    }

    void start(String... topics) throws Exception {
        for (String topic : topics) {
            this.routeController.startRoute(KafkaTestRecords.consumerRoute(topic));
        }
    }

    void stop(String topic) throws Exception {
        KafkaTestRecords.stopRetryConsumer(this.routeController, KafkaTestRecords.consumerRoute(topic));
    }

    EndpointCircuitBreakerRepository breakers() {
        return this.application.get(EndpointCircuitBreakerRepository.class);
    }

    CassandraTestRows rows() {
        return this.application.rows();
    }

    EndpointCircuitBreaker openBreaker(WebhookEvent webhookEvent, Instant openUntil) {
        EndpointCircuitBreaker endpointCircuitBreaker = EndpointCircuitBreakerFixtures.open(endpointHealthKey(webhookEvent), 1L, DECIDED_AT.minusSeconds(1), openUntil);
        Assertions.assertThat(this.breakers().insertIfAbsent(endpointCircuitBreaker)).isTrue();
        return endpointCircuitBreaker;
    }

    RecordMetadata send(String topic, int partition, WebhookEvent webhookEvent) throws Exception {
        return this.kafkaProducer.send(new ProducerRecord<>(topic, partition, webhookEvent.getEndpointId(), webhookEvent)).get(10, TimeUnit.SECONDS);
    }

    KafkaConsumer<String, Object> consumer(String... topics) {
        Map<TopicPartition, Long> topicOffsets = new HashMap<>(this.initialOffsets);
        topicOffsets.keySet().removeIf(topicPartition -> !List.of(topics).contains(topicPartition.topic()));
        return KafkaTestRecords.consumer(topicOffsets);
    }

    // Consumes one deferred record at the given time and returns the deferral that replaces it.
    ConsumerRecord<String, Object> consumeAt(Instant instant, ConsumerRecord<String, Object> deferralConsumerRecord, KafkaConsumer<String, Object> retryKafkaConsumer) throws Exception {
        this.currentInstantReference.set(instant);
        this.start(deferralConsumerRecord.topic());
        ConsumerRecord<String, Object> nextDeferralConsumerRecord = KafkaTestRecords.awaitRecord(retryKafkaConsumer, ((WebhookEvent) deferralConsumerRecord.value()).getEventId());
        this.awaitCommit(deferralConsumerRecord);
        // A waiting consumer does not recalculate its delay until it restarts.
        this.stop(deferralConsumerRecord.topic());
        return nextDeferralConsumerRecord;
    }

    void awaitCommit(ConsumerRecord<String, Object> consumerRecord) throws Exception {
        KafkaTestRecords.awaitCommit(this.adminClient, this.groupPrefix + consumerRecord.topic(), consumerRecord);
    }

    void awaitCommit(RecordMetadata recordMetadata) throws Exception {
        this.awaitCommit(new ConsumerRecord<>(recordMetadata.topic(), recordMetadata.partition(), recordMetadata.offset(), null, null));
    }

    long committedOffset(ConsumerRecord<String, Object> consumerRecord) throws Exception {
        return KafkaTestRecords.committedOffset(this.adminClient, this.groupPrefix + consumerRecord.topic(), new TopicPartition(consumerRecord.topic(), consumerRecord.partition()));
    }

    long committedOffset(RecordMetadata recordMetadata) throws Exception {
        return KafkaTestRecords.committedOffset(this.adminClient, this.groupPrefix + recordMetadata.topic(), new TopicPartition(recordMetadata.topic(), recordMetadata.partition()));
    }

    long publishedCount(String topic) throws Exception {
        return KafkaTestRecords.endOffsets(this.adminClient, topic).entrySet().stream().mapToLong(entry -> entry.getValue() - this.initialOffsets.get(entry.getKey())).sum();
    }

    static void assertDeferral(ConsumerRecord<String, Object> consumerRecord, String expectedTopic, WebhookEvent webhookEvent, Instant expectedNextEligibleAt) {
        Assertions.assertThat(consumerRecord.topic()).isEqualTo(expectedTopic);
        Assertions.assertThat(consumerRecord.key()).isEqualTo(webhookEvent.getEndpointId());
        Assertions.assertThat(consumerRecord.value()).isEqualTo(WebhookEvent.newBuilder(webhookEvent).setNextEligibleAt(expectedNextEligibleAt).build());
    }

    static WebhookEvent event(UUID endpointId, int priorAttempts, Instant nextEligibleAt) {
        return new WebhookEvent(UUID.randomUUID().toString(), "deferral.test", CassandraTestRows.TENANT_ID.toString(), endpointId.toString(), Instant.parse("2026-01-01T11:00:00Z"), ByteBuffer.wrap(new byte[]{0x7b, 0x20, 0x7d}), priorAttempts, nextEligibleAt, priorAttempts, 0, 0, null);
    }

    static DeliveryKey deliveryKey(WebhookEvent webhookEvent) {
        return CassandraTestRows.deliveryKey(UUID.fromString(webhookEvent.getEventId()), UUID.fromString(webhookEvent.getEndpointId()));
    }

    static EndpointHealthKey endpointHealthKey(WebhookEvent webhookEvent) {
        return new EndpointHealthKey(UUID.fromString(webhookEvent.getTenantId()), UUID.fromString(webhookEvent.getEndpointId()));
    }

    @Override
    public void close() {
        // Resources close in reverse order. A failed close does not skip the rest, and unset fields are ignored.
        try (this.replayTestStore; this.webhookTestReceiver; this.adminClient; this.kafkaProducer) {
            if (Objects.nonNull(this.application)) {
                this.application.close();
            }
        }
    }
}
