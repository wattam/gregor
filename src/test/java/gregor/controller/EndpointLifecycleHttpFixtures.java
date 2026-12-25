package gregor.controller;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class EndpointLifecycleHttpFixtures {

    static final String RECORD_PATH = "/api/endpoint-lifecycle/00000000-0000-0000-0000-000000000001/00000000-0000-0000-0000-000000000002";
    static final String INVALID_REQUEST_DETAIL = "The path or request body is invalid.";
    static final String UNSUPPORTED_MEDIA_TYPE_DETAIL = "The request body must be application/json.";

    static MockHttpServletRequestBuilder command(String path, @Nullable String contentType, String body) {
        MockHttpServletRequestBuilder mockHttpServletRequestBuilder = MockMvcRequestBuilders.post(path).content(body.getBytes(StandardCharsets.UTF_8));
        return Objects.isNull(contentType) ? mockHttpServletRequestBuilder : mockHttpServletRequestBuilder.header(HttpHeaders.CONTENT_TYPE, contentType);
    }

    static String body(long expectedRevision, String actor, String reason) {
        return "{\"expectedRevision\":%d,\"actor\":\"%s\",\"reason\":\"%s\"}".formatted(expectedRevision, actor, reason);
    }

    static void assertProblem(ObjectMapper objectMapper, MockHttpServletResponse mockHttpServletResponse, int status, String title, String detail) {
        Assertions.assertThat(mockHttpServletResponse.getStatus()).isEqualTo(status);
        Assertions.assertThat(mockHttpServletResponse.getContentType()).isEqualTo("application/problem+json");
        JsonNode jsonNode = objectMapper.readTree(mockHttpServletResponse.getContentAsByteArray());
        Assertions.assertThat(jsonNode.propertyNames()).isSubsetOf("type", "status", "title", "detail", "instance");
        Assertions.assertThat(jsonNode.get("status").asInt()).isEqualTo(status);
        Assertions.assertThat(jsonNode.get("title").asString()).isEqualTo(title);
        Assertions.assertThat(jsonNode.get("detail").asString()).isEqualTo(detail);
    }
}
