package gregor.controller;

import gregor.config.OfflineKafkaTest;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.ReplayCommandRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ReplayRequestBodyTests {

    private static final UUID OCCURRENCE_ID = UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff");
    private static final String MULTIPART_TYPE = "multipart/form-data; boundary=fixture";
    private static final String MULTIPART_BODY = "--fixture\r\nContent-Disposition: form-data; name=\"data\"\r\n\r\nbytes\r\n--fixture--\r\n";

    @LocalServerPort
    private int port;
    @Autowired
    private ObjectMapper objectMapper;
    @MockitoBean
    private DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;
    @MockitoBean
    private ReplayCommandRepository replayCommandRepository;

    @ParameterizedTest
    @ValueSource(strings = {MULTIPART_TYPE, "multipart/form-data", "application/x-www-form-urlencoded"})
    void rejectsChunkedBodiesBeforeServletFormParsingOrAdmission(String contentType) throws Exception {
        byte[] bodyBytes = (Objects.equals(contentType, "application/x-www-form-urlencoded") ? "data=bytes" : MULTIPART_BODY).getBytes(StandardCharsets.UTF_8);
        HttpResponse<String> response = this.post(contentType, HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(bodyBytes)));

        Assertions.assertThat(response.statusCode()).isEqualTo(400);
        JsonNode jsonNode = this.objectMapper.readTree(response.body());
        Assertions.assertThat(jsonNode.get("title").asString()).isEqualTo("Invalid request");
        Assertions.assertThat(jsonNode.get("detail").asString()).isEqualTo("An occurrence UUID and an empty request body are required.");
        Mockito.verifyNoInteractions(this.deadLetterOccurrenceRepository, this.replayCommandRepository);
    }

    @Test
    void admitsAnEmptyRequestToLookupRegardlessOfMultipartContentType() throws Exception {
        HttpResponse<String> response = this.post("multipart/form-data", HttpRequest.BodyPublishers.noBody());

        Assertions.assertThat(response.statusCode()).isEqualTo(404);
        Mockito.verify(this.deadLetterOccurrenceRepository).findById(OCCURRENCE_ID);
        Mockito.verifyNoInteractions(this.replayCommandRepository);
    }

    private HttpResponse<String> post(String contentType, HttpRequest.BodyPublisher bodyPublisher) throws Exception {
        HttpRequest httpRequest = HttpRequest
                .newBuilder(URI.create("http://localhost:" + this.port + "/api/dead-letter-occurrences/" + OCCURRENCE_ID + "/replay"))
                .header("Content-Type", contentType)
                .timeout(Duration.ofSeconds(10))
                .POST(bodyPublisher)
                .build();
        try (HttpClient httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()) {
            return httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString());
        }
    }
}
