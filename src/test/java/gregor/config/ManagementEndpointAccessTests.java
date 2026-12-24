package gregor.config;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "management.endpoints.web.exposure.include=*")
class ManagementEndpointAccessTests {

    @LocalServerPort
    private int port;

    @ParameterizedTest
    @CsvSource({"/actuator/metrics, 200", "/actuator/health, 404", "/actuator/env, 404", "/actuator/beans, 404", "/actuator/loggers, 404"})
    void deniesAccessToEveryOtherEndpointEvenWhenAllAreExposed(String path, int status) throws Exception {
        HttpRequest httpRequest = HttpRequest.newBuilder(URI.create("http://localhost:" + this.port + path)).timeout(Duration.ofSeconds(10)).build();
        try (HttpClient httpClient = HttpClient.newHttpClient()) {
            Assertions.assertThat(httpClient.send(httpRequest, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(status);
        }
    }
}
