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
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MetricsEndpointTests {

    @LocalServerPort
    private int port;

    @ParameterizedTest
    @CsvSource({
            "/actuator/metrics, 200",
            "/actuator/metrics/jvm.memory.used, 200",
            "/actuator, 404",
            "/actuator/health, 404",
            "/actuator/env, 404",
            "/actuator/info, 404",
            "/actuator/beans, 404",
            "/actuator/configprops, 404",
            "/actuator/loggers, 404",
            "/actuator/mappings, 404",
            "/actuator/threaddump, 404"
    })
    void exposesOnlyMetricsOnTheApplicationPort(String path, int status) throws Exception {
        HttpRequest httpRequest = HttpRequest.newBuilder(URI.create("http://localhost:" + this.port + path)).timeout(Duration.ofSeconds(10)).build();
        try (HttpClient httpClient = HttpClient.newHttpClient()) {
            Assertions.assertThat(httpClient.send(httpRequest, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(status);
        }
    }
}
