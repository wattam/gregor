package gregor.integration;

import gregor.entity.EndpointHealthKey;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Import(CassandraTestRows.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ContextConfiguration(initializers = LiveInfrastructureInitializer.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MeterTagsIntegrationTests {

    // A distinctive loopback address. macOS needs an alias for it.
    private static final String RECEIVER_HOST = "127.77.0.1";
    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = new EndpointHealthKey(UUID.randomUUID(), UUID.randomUUID());
    private static final String RECORD_PATH = "/api/endpoint-health/" + ENDPOINT_HEALTH_KEY.tenantId() + "/" + ENDPOINT_HEALTH_KEY.endpointId();
    private static final WebhookTestReceiver WEBHOOK_TEST_RECEIVER = WebhookTestReceiver.start(RECEIVER_HOST, _ -> 204);

    @LocalServerPort
    private int serverPort;
    @Autowired
    private CassandraTestRows cassandraTestRows;
    @Autowired
    private ObjectMapper objectMapper;

    @DynamicPropertySource
    static void configureInfrastructure(DynamicPropertyRegistry dynamicPropertyRegistry) {
        dynamicPropertyRegistry.add("gregor.webhook.tenant-id", () -> ENDPOINT_HEALTH_KEY.tenantId().toString());
        dynamicPropertyRegistry.add("gregor.webhook.endpoint-id", () -> ENDPOINT_HEALTH_KEY.endpointId().toString());
        dynamicPropertyRegistry.add("gregor.webhook.receiver-url", WEBHOOK_TEST_RECEIVER::uri);
        dynamicPropertyRegistry.add("gregor.webhook.response-timeout", () -> "5s");
        dynamicPropertyRegistry.add("gregor.webhook.signing-secret", () -> "whsec_MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=");
    }

    @AfterAll
    static void stopReceiver() {
        WEBHOOK_TEST_RECEIVER.close();
    }

    @Test
    void exposesNoIdentifiersOrReceiverLocationAfterRealTraffic() throws Exception {
        try (HttpClient httpClient = HttpClient.newHttpClient()) {
            Assertions.assertThat(this.send(httpClient, this.request(RECORD_PATH)).statusCode()).as("no attempt is stored yet").isEqualTo(404);
            HttpRequest eventHttpRequest = HttpRequest.newBuilder(this.uri("/api/events")).header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString("{\"eventType\":\"meter-tags.test\",\"payload\":{}}")).build();
            HttpResponse<String> eventHttpResponse = this.send(httpClient, eventHttpRequest);
            Assertions.assertThat(eventHttpResponse.statusCode()).isEqualTo(202);
            String eventId = this.objectMapper.readTree(eventHttpResponse.body()).get("eventId").asString();
            WEBHOOK_TEST_RECEIVER.awaitRequests(eventId, 1);
            this.awaitHealthyRecord(httpClient);
            Assertions.assertThat(this.send(httpClient, this.request("/api/endpoint-health?tenantId=" + ENDPOINT_HEALTH_KEY.tenantId())).statusCode()).isEqualTo(200);
            this.awaitServerUris(httpClient);

            Map<String, Map<String, List<String>>> meterTags = this.meterTags(httpClient);

            Assertions.assertThat(meterTags).containsKeys("jvm.memory.used", "http.server.requests", "http.client.requests", "gregor.endpoint.health.transitions");
            List<String> privateValues = List.of(ENDPOINT_HEALTH_KEY.tenantId().toString(), ENDPOINT_HEALTH_KEY.endpointId().toString(), eventId, RECEIVER_HOST, WEBHOOK_TEST_RECEIVER.uri());
            meterTags.forEach((meterName, tags) -> tags.forEach(
                    (tagName, tagValues) -> Assertions.assertThat(tagValues).as(meterName + " " + tagName).allSatisfy(tagValue -> Assertions.assertThat(tagValue).doesNotContainIgnoringCase(privateValues.toArray(String[]::new)))
            ));
            Assertions.assertThat(meterTags.get("http.client.requests"))
                    .containsEntry("client.name", List.of("none"))
                    .containsEntry("method", List.of("POST"))
                    .containsEntry("status", List.of("204"))
                    .containsEntry("outcome", List.of("SUCCESS"));
            Assertions.assertThat(meterTags.get("gregor.endpoint.health.transitions")).containsOnlyKeys("from", "to");
        }
    }

    private void awaitHealthyRecord(HttpClient httpClient) throws Exception {
        Instant deadline = Instant.now().plusSeconds(30);
        while (Instant.now().isBefore(deadline)) {
            if (!this.cassandraTestRows.healthRows(ENDPOINT_HEALTH_KEY).isEmpty()) {
                HttpResponse<String> httpResponse = this.send(httpClient, this.request(RECORD_PATH));
                Assertions.assertThat(httpResponse.statusCode()).isEqualTo(200);
                Assertions.assertThat(this.objectMapper.readTree(httpResponse.body()).get("state").asString()).isEqualTo("HEALTHY");
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("The delivery was not projected");
    }

    // The server records a request after it sends the response.
    private void awaitServerUris(HttpClient httpClient) throws Exception {
        List<String> uriTemplates = List.of("/api/events", "/api/endpoint-health", "/api/endpoint-health/{tenantId}/{endpointId}");
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            if (this.tags(httpClient, "http.server.requests").getOrDefault("uri", List.of()).containsAll(uriTemplates)) {
                return;
            }
            Thread.sleep(50L);
        }
        throw new AssertionError("HTTP server metrics do not contain the route templates");
    }

    private Map<String, Map<String, List<String>>> meterTags(HttpClient httpClient) throws Exception {
        Map<String, Map<String, List<String>>> meterTags = new LinkedHashMap<>();
        HttpResponse<String> httpResponse = this.send(httpClient, this.request("/actuator/metrics"));
        Assertions.assertThat(httpResponse.statusCode()).isEqualTo(200);
        for (JsonNode nameJsonNode : this.objectMapper.readTree(httpResponse.body()).get("names")) {
            meterTags.put(nameJsonNode.asString(), this.tags(httpClient, nameJsonNode.asString()));
        }
        return meterTags;
    }

    private Map<String, List<String>> tags(HttpClient httpClient, String meterName) throws Exception {
        HttpResponse<String> httpResponse = this.send(httpClient, this.request("/actuator/metrics/" + meterName));
        Assertions.assertThat(httpResponse.statusCode()).as(meterName).isEqualTo(200);
        Map<String, List<String>> tags = new LinkedHashMap<>();
        this.objectMapper.readTree(httpResponse.body()).path("availableTags").forEach(tagJsonNode -> tags.put(tagJsonNode.get("tag").asString(), tagJsonNode.get("values").valueStream().map(JsonNode::asString).toList()));
        return tags;
    }

    private HttpRequest request(String path) {
        return HttpRequest.newBuilder(this.uri(path)).timeout(Duration.ofSeconds(10)).build();
    }

    private HttpResponse<String> send(HttpClient httpClient, HttpRequest httpRequest) throws Exception {
        return httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
    }

    private URI uri(String path) {
        return URI.create("http://localhost:" + this.serverPort + path);
    }
}
