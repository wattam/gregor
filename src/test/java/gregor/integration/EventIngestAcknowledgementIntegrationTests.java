package gregor.integration;

import gregor.avro.WebhookEvent;
import org.apache.camel.CamelContext;
import org.apache.camel.component.kafka.DefaultKafkaClientFactory;
import org.apache.camel.component.kafka.KafkaComponent;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

@ContextConfiguration(initializers = LiveInfrastructureInitializer.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "camel.main.auto-startup=false")
class EventIngestAcknowledgementIntegrationTests {

    private static final String TOPIC = "webhook-events";

    @LocalServerPort
    private int serverPort;
    @Autowired
    private CamelContext camelContext;
    @Autowired
    private ObjectMapper objectMapper;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waitsForTheKafkaAcknowledgementBeforeReportingAcceptance(boolean loseAcknowledgement) throws Exception {
        String fixtureTopic = "gregor-it-ingest-" + UUID.randomUUID();
        CompletableFuture<WebhookEvent> brokerAcknowledged = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        this.camelContext.getComponent("kafka", KafkaComponent.class).setKafkaClientFactory(new DefaultKafkaClientFactory() {
            @Override
            public Producer<Object, Object> getProducer(Properties properties) {
                return new KafkaProducer<>(properties) {
                    @Override
                    public Future<RecordMetadata> send(ProducerRecord<Object, Object> producerRecord, Callback callback) {
                        CompletableFuture<RecordMetadata> observedResult = new CompletableFuture<>();
                        Assertions.assertThat(producerRecord.topic()).isEqualTo(TOPIC);
                        ProducerRecord<Object, Object> fixtureRecord = new ProducerRecord<>(fixtureTopic, producerRecord.partition(), producerRecord.timestamp(), producerRecord.key(), producerRecord.value(), producerRecord.headers());
                        super.send(
                                fixtureRecord,
                                (recordMetadata, exception) -> {
                                    if (Objects.nonNull(exception)) {
                                        brokerAcknowledged.completeExceptionally(exception);
                                    } else {
                                        brokerAcknowledged.complete((WebhookEvent) producerRecord.value());
                                    }
                                    release.whenComplete((_, _) -> {
                                        Exception reportedFailure = loseAcknowledgement ? new IllegalStateException("private-broker-failure-marker") : exception;
                                        if (Objects.isNull(reportedFailure)) {
                                            observedResult.complete(recordMetadata);
                                        } else {
                                            observedResult.completeExceptionally(reportedFailure);
                                        }
                                        if (Objects.nonNull(callback)) {
                                            callback.onCompletion(recordMetadata, reportedFailure);
                                        }
                                    });
                                }
                        );
                        return observedResult;
                    }
                };
            }
        });
        HttpRequest httpRequest = HttpRequest
                .newBuilder(URI.create("http://127.0.0.1:" + this.serverPort + "/api/events"))
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString("{\"eventType\":\"order.created\",\"payload\":{\"orderId\":\"123\"}}"))
                .build();

        try (AdminClient adminClient = KafkaTestRecords.adminClient()) {
            adminClient.createTopics(List.of(new NewTopic(fixtureTopic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            try (
                    KafkaConsumer<String, Object> kafkaConsumer = KafkaTestRecords.consumer(KafkaTestRecords.endOffsets(adminClient, fixtureTopic));
                    HttpClient httpClient = HttpClient.newHttpClient()
            ) {
                CompletableFuture<HttpResponse<String>> response = httpClient.sendAsync(httpRequest, HttpResponse.BodyHandlers.ofString());
                try {
                    WebhookEvent webhookEvent = brokerAcknowledged.get(15, TimeUnit.SECONDS);
                    Assertions.assertThat(KafkaTestRecords.awaitRecord(kafkaConsumer, webhookEvent.getEventId()).key()).isEqualTo(webhookEvent.getEndpointId());
                    Assertions.assertThat(response).isNotDone();

                    release.complete(null);
                    HttpResponse<String> httpResponse = response.get(15, TimeUnit.SECONDS);
                    if (loseAcknowledgement) {
                        Assertions.assertThat(httpResponse.statusCode()).isEqualTo(503);
                        Assertions.assertThat(httpResponse.body())
                                .contains("\"title\":\"Event publication unavailable\"")
                                .contains("\"detail\":\"The event could not be published.\"")
                                .doesNotContain("eventId", "Kafka", "private-broker-failure-marker");
                    } else {
                        Assertions.assertThat(httpResponse.statusCode()).isEqualTo(202);
                        Assertions.assertThat(this.objectMapper.readTree(httpResponse.body()).get("eventId").asString()).isEqualTo(webhookEvent.getEventId());
                    }
                } finally {
                    release.complete(null);
                }
            } finally {
                adminClient.deleteTopics(List.of(fixtureTopic)).all().get(15, TimeUnit.SECONDS);
            }
        }
    }
}
