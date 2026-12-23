package gregor.controller;

import gregor.config.OfflineKafkaTest;
import gregor.dto.DeliveryOutcome;
import gregor.dto.EndpointHealthCursor;
import gregor.dto.EndpointHealthQuery;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import gregor.entity.StoredEndpointHealth;
import gregor.repository.EndpointHealthRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;

@OfflineKafkaTest
@SpringBootTest
class EndpointHealthControllerTests {

    private static final String LIST_PATH = "/api/endpoint-health";
    private static final String RECORD_PATH = "/api/endpoint-health/{tenantId}/{endpointId}";
    private static final String CANONICAL_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final EndpointHealthKey SECOND_ENDPOINT_HEALTH_KEY = new EndpointHealthKey(ENDPOINT_HEALTH_KEY.tenantId(), UUID.fromString("00000000-0000-0000-0000-000000000003"));
    // The cursor holds token 7 and ENDPOINT_HEALTH_KEY.
    private static final String CURSOR = "AAAAAAAAAAcAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAg";
    private static final EndpointHealthCursor ENDPOINT_HEALTH_CURSOR = new EndpointHealthCursor(7L, ENDPOINT_HEALTH_KEY);
    private static final EndpointHealthQuery DEFAULT_QUERY = new EndpointHealthQuery(null, null, 50, null);

    @Autowired
    private WebApplicationContext webApplicationContext;
    @Autowired
    private ObjectMapper objectMapper;
    @MockitoBean
    private EndpointHealthRepository endpointHealthRepository;

    private MockMvc mockMvc;

    @BeforeEach
    void configureMvc() {
        this.mockMvc = MockMvcBuilders.webAppContextSetup(this.webApplicationContext).build();
    }

    @Test
    void returnsOneRecordWithItsRecentFailures() throws Exception {
        this.storeRecord(degraded(EndpointHealthFixtures.signals("SF")));

        MockHttpServletResponse response = this.getRecord();

        this.assertJson(
                response,
                """
                {
                    "tenantId": "00000000-0000-0000-0000-000000000001",
                    "endpointId": "00000000-0000-0000-0000-000000000002",
                    "state": "DEGRADED",
                    "transitionedAt": "2026-01-01T12:01:00Z",
                    "newestAttemptedAt": "2026-01-01T12:01:00Z",
                    "consecutiveFailures": 1,
                    "consecutiveSuccesses": 0,
                    "recentFailures": [{
                        "eventId": "00000000-0000-0000-0000-000000000002",
                        "replayCount": 0,
                        "attemptNumber": 1,
                        "attemptedAt": "2026-01-01T12:01:00Z",
                        "outcome": "RETRYABLE_FAILURE",
                        "httpStatus": 503,
                        "failureType": "HTTP_FAILURE"
                    }]
                }
                """
        );
    }

    @Test
    void returnsAnEmptyFailureArrayForARecordWithoutFailures() throws Exception {
        this.storeRecord(healthy(ENDPOINT_HEALTH_KEY));

        MockHttpServletResponse response = this.getRecord();

        this.assertJson(
                response,
                """
                {
                    "tenantId": "00000000-0000-0000-0000-000000000001",
                    "endpointId": "00000000-0000-0000-0000-000000000002",
                    "state": "HEALTHY",
                    "transitionedAt": "2026-01-01T12:00:00Z",
                    "newestAttemptedAt": "2026-01-01T12:00:00Z",
                    "consecutiveFailures": 0,
                    "consecutiveSuccesses": 1,
                    "recentFailures": []
                }
                """
        );
    }

    @ParameterizedTest
    @CsvSource({"HTTP_FAILURE, HTTP_FAILURE", "TIMEOUT, TIMEOUT", "INVALID_RESPONSE, INVALID_RESPONSE", "CONNECTION_FAILURE, CONNECTION_FAILURE", "PRIVATE_FAILURE,", "timeout,", ","})
    void returnsOnlyKnownFailureTypes(String storedFailureType, String returnedFailureType) throws Exception {
        this.storeRecord(degraded(List.of(new EndpointHealthSignal(new UUID(0L, 1L), 2, 3, EndpointHealthFixtures.FIRST_ATTEMPTED_AT, DeliveryOutcome.PERMANENT_FAILURE, null, storedFailureType))));

        MockHttpServletResponse response = this.getRecord();

        Assertions.assertThat(response.getStatus()).isEqualTo(200);
        JsonNode failureJsonNode = this.objectMapper.readTree(response.getContentAsString()).get("recentFailures").get(0);
        Assertions.assertThat(failureJsonNode.path("failureType").asString(null)).isEqualTo(returnedFailureType);
        Assertions.assertThat(failureJsonNode.has("failureType")).isEqualTo(Objects.nonNull(returnedFailureType));
        Assertions.assertThat(failureJsonNode.has("httpStatus")).isFalse();
    }

    @Test
    void returnsTheTenNewestFailuresNewestFirst() throws Exception {
        this.storeRecord(EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 12L, EndpointHealthState.UNHEALTHY, EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plusSeconds(240), 12, 0, EndpointHealthFixtures.signals("F".repeat(12))));

        JsonNode responseJsonNode = this.objectMapper.readTree(this.getRecord().getContentAsString());

        Assertions.assertThat(responseJsonNode.get("recentFailures").valueStream().map(failureJsonNode -> UUID.fromString(failureJsonNode.get("eventId").asString())))
                .containsExactlyElementsOf(IntStream.rangeClosed(3, 12).mapToObj(eventNumber -> new UUID(0L, eventNumber)).toList().reversed());
    }

    @Test
    void reportsAnUnknownEndpoint() throws Exception {
        Mockito.when(this.endpointHealthRepository.findStoredByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty());

        this.assertProblem(this.getRecord(), 404, "Endpoint health not found", "The endpoint has no health record.");
    }

    @Test
    void reportsUnreadableAndInconsistentRecordsAsUnavailable() throws Exception {
        for (StoredEndpointHealth storedEndpointHealth : List.of(new StoredEndpointHealth(ENDPOINT_HEALTH_KEY, 7L, null), stored(7L, inconsistent(ENDPOINT_HEALTH_KEY)))) {
            Mockito.when(this.endpointHealthRepository.findStoredByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(storedEndpointHealth));

            this.assertUnavailable(this.getRecord());
        }
    }

    @Test
    void reportsStorageFailuresOnBothPathsWithoutPrivateDetails() throws Exception {
        IllegalStateException exception = new IllegalStateException("private storage detail");
        Mockito.when(this.endpointHealthRepository.findStoredByKey(ENDPOINT_HEALTH_KEY)).thenThrow(exception);
        Mockito.when(this.endpointHealthRepository.findStored(DEFAULT_QUERY, 51)).thenThrow(exception);

        this.assertUnavailable(this.getRecord());
        this.assertUnavailable(this.perform(MockMvcRequestBuilders.get(LIST_PATH)));
    }

    @Test
    void returnsValidAndInvalidItemsWithACursorForTheLastReturnedItem() throws Exception {
        EndpointHealthKey thirdEndpointHealthKey = new EndpointHealthKey(ENDPOINT_HEALTH_KEY.tenantId(), UUID.fromString("00000000-0000-0000-0000-000000000004"));
        EndpointHealthQuery endpointHealthQuery = new EndpointHealthQuery(null, null, 3, null);
        Mockito.when(this.endpointHealthRepository.findStored(endpointHealthQuery, 4)).thenReturn(List.of(
                stored(5L, healthy(SECOND_ENDPOINT_HEALTH_KEY)),
                stored(6L, inconsistent(thirdEndpointHealthKey)),
                new StoredEndpointHealth(ENDPOINT_HEALTH_KEY, 7L, null),
                stored(8L, healthy(new EndpointHealthKey(ENDPOINT_HEALTH_KEY.tenantId(), UUID.fromString("00000000-0000-0000-0000-000000000005"))))
        ));

        MockHttpServletResponse response = this.perform(MockMvcRequestBuilders.get(LIST_PATH).queryParam("limit", "3"));

        this.assertJson(
                response,
                """
                {
                    "items": [
                        {
                            "tenantId": "00000000-0000-0000-0000-000000000001",
                            "endpointId": "00000000-0000-0000-0000-000000000003",
                            "state": "HEALTHY",
                            "transitionedAt": "2026-01-01T12:00:00Z",
                            "newestAttemptedAt": "2026-01-01T12:00:00Z",
                            "consecutiveFailures": 0,
                            "consecutiveSuccesses": 1
                        },
                        {"tenantId": "00000000-0000-0000-0000-000000000001", "endpointId": "00000000-0000-0000-0000-000000000004", "invalid": true},
                        {"tenantId": "00000000-0000-0000-0000-000000000001", "endpointId": "00000000-0000-0000-0000-000000000002", "invalid": true}
                    ],
                    "nextCursor": "%s"
                }
                """.formatted(CURSOR)
        );
    }

    @Test
    void omitsTheCursorWhenTheRemainingRecordsFillThePage() throws Exception {
        Mockito.when(this.endpointHealthRepository.findStored(new EndpointHealthQuery(null, null, 2, null), 3)).thenReturn(List.of(
                new StoredEndpointHealth(ENDPOINT_HEALTH_KEY, 7L, null),
                new StoredEndpointHealth(SECOND_ENDPOINT_HEALTH_KEY, 8L, null)
        ));

        JsonNode responseJsonNode = this.objectMapper.readTree(this.perform(MockMvcRequestBuilders.get(LIST_PATH).queryParam("limit", "2")).getContentAsString());

        Assertions.assertThat(responseJsonNode.propertyNames()).containsExactly("items");
        Assertions.assertThat(responseJsonNode.get("items").size()).isEqualTo(2);
    }

    @Test
    void returnsAnEmptyItemArrayWhenNothingMatches() throws Exception {
        Mockito.when(this.endpointHealthRepository.findStored(DEFAULT_QUERY, 51)).thenReturn(List.of());

        this.assertJson(this.perform(MockMvcRequestBuilders.get(LIST_PATH)), "{\"items\": []}");
    }

    @ParameterizedTest
    @MethodSource("validListRequests")
    void passesValidatedParametersToTheRepository(MockHttpServletRequestBuilder requestBuilder, EndpointHealthQuery endpointHealthQuery, int maximumRecords) throws Exception {
        Assertions.assertThat(this.perform(requestBuilder).getStatus()).isEqualTo(200);

        Mockito.verify(this.endpointHealthRepository).findStored(endpointHealthQuery, maximumRecords);
        Mockito.verifyNoMoreInteractions(this.endpointHealthRepository);
    }

    private static Stream<Arguments> validListRequests() {
        UUID canonicalId = UUID.fromString(CANONICAL_ID);
        return Stream.of(
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH), DEFAULT_QUERY, 51),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("limit", "1"), new EndpointHealthQuery(null, null, 1, null), 2),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("limit", "10"), new EndpointHealthQuery(null, null, 10, null), 11),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("limit", "99"), new EndpointHealthQuery(null, null, 99, null), 100),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("limit", "100"), new EndpointHealthQuery(null, null, 100, null), 101),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("tenantId", CANONICAL_ID), new EndpointHealthQuery(canonicalId, null, 50, null), 51),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("tenantId", "AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA"), new EndpointHealthQuery(canonicalId, null, 50, null), 51),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("state", "HEALTHY"), new EndpointHealthQuery(null, EndpointHealthState.HEALTHY, 50, null), 51),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("state", "DEGRADED"), new EndpointHealthQuery(null, EndpointHealthState.DEGRADED, 50, null), 51),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("state", "UNHEALTHY"), new EndpointHealthQuery(null, EndpointHealthState.UNHEALTHY, 50, null), 51),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("cursor", CURSOR), new EndpointHealthQuery(null, null, 50, ENDPOINT_HEALTH_CURSOR), 51),
                Arguments.of(MockMvcRequestBuilders.get(LIST_PATH).queryParam("unknown", "", "value").queryParam("State", "ignored"), DEFAULT_QUERY, 51),
                Arguments.of(
                        MockMvcRequestBuilders.get(LIST_PATH).queryParam("tenantId", CANONICAL_ID).queryParam("state", "DEGRADED").queryParam("limit", "20").queryParam("cursor", CURSOR),
                        new EndpointHealthQuery(canonicalId, EndpointHealthState.DEGRADED, 20, ENDPOINT_HEALTH_CURSOR),
                        21
                )
        );
    }

    @Test
    void acceptsUppercasePathIds() throws Exception {
        UUID canonicalId = UUID.fromString(CANONICAL_ID);

        Assertions.assertThat(this.perform(MockMvcRequestBuilders.get(RECORD_PATH, "AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA", "AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA")).getStatus()).isEqualTo(404);

        Mockito.verify(this.endpointHealthRepository).findStoredByKey(new EndpointHealthKey(canonicalId, canonicalId));
    }

    @ParameterizedTest
    @ValueSource(strings = {"1-2-3-4-5", "not-a-uuid", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaZ", " aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"})
    void rejectsNoncanonicalIdsWithoutARead(String id) throws Exception {
        this.assertInvalid(MockMvcRequestBuilders.get(RECORD_PATH, id, CANONICAL_ID));
        this.assertInvalid(MockMvcRequestBuilders.get(RECORD_PATH, CANONICAL_ID, id));
        this.assertInvalid(MockMvcRequestBuilders.get(LIST_PATH).queryParam("tenantId", id));
    }

    @ParameterizedTest
    @ValueSource(strings = {"healthy", "Healthy", "NONE", " HEALTHY", "HEALTHY,DEGRADED"})
    void rejectsUnknownStatesWithoutARead(String state) throws Exception {
        this.assertInvalid(MockMvcRequestBuilders.get(LIST_PATH).queryParam("state", state));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "101", "-1", "+1", "01", "050", "1.0", "1e1", "0x10", " 1", "1 ", "1\n", "ten", "٥", "4294967297"})
    void rejectsInvalidLimitsWithoutARead(String limit) throws Exception {
        this.assertInvalid(MockMvcRequestBuilders.get(LIST_PATH).queryParam("limit", limit));
    }

    // EndpointHealthCursorCodecTests covers each malformed form.
    @ParameterizedTest
    @ValueSource(strings = {"malformed", CURSOR + "=="})
    void rejectsMalformedCursorsWithoutARead(String cursor) throws Exception {
        this.assertInvalid(MockMvcRequestBuilders.get(LIST_PATH).queryParam("cursor", cursor));
    }

    @ParameterizedTest
    @CsvSource({"tenantId, " + CANONICAL_ID, "state, HEALTHY", "limit, 10", "cursor, " + CURSOR})
    void rejectsEmptyAndRepeatedKnownParametersWithoutARead(String parameterName, String value) throws Exception {
        this.assertInvalid(MockMvcRequestBuilders.get(LIST_PATH).queryParam(parameterName, ""));
        this.assertInvalid(MockMvcRequestBuilders.get(LIST_PATH).queryParam(parameterName, value, value));
        this.assertInvalid(MockMvcRequestBuilders.get(LIST_PATH).queryParam(parameterName, value, ""));
    }

    private void storeRecord(EndpointHealth endpointHealth) {
        Mockito.when(this.endpointHealthRepository.findStoredByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(stored(7L, endpointHealth)));
    }

    private MockHttpServletResponse getRecord() throws Exception {
        return this.perform(MockMvcRequestBuilders.get(RECORD_PATH, ENDPOINT_HEALTH_KEY.tenantId(), ENDPOINT_HEALTH_KEY.endpointId()));
    }

    private MockHttpServletResponse perform(MockHttpServletRequestBuilder requestBuilder) throws Exception {
        return this.mockMvc.perform(requestBuilder).andReturn().getResponse();
    }

    private void assertJson(MockHttpServletResponse response, String expectedJson) throws Exception {
        Assertions.assertThat(response.getStatus()).isEqualTo(200);
        Assertions.assertThat(this.objectMapper.readTree(response.getContentAsString())).isEqualTo(this.objectMapper.readTree(expectedJson));
    }

    private void assertInvalid(MockHttpServletRequestBuilder requestBuilder) throws Exception {
        this.assertProblem(this.perform(requestBuilder), 400, "Invalid request", "A path or query parameter is invalid.");
        Mockito.verifyNoInteractions(this.endpointHealthRepository);
    }

    private void assertUnavailable(MockHttpServletResponse response) throws Exception {
        this.assertProblem(response, 503, "Endpoint health unavailable", "Endpoint health could not be read.");
    }

    private void assertProblem(MockHttpServletResponse response, int status, String title, String detail) throws Exception {
        Assertions.assertThat(response.getStatus()).isEqualTo(status);
        Assertions.assertThat(response.getContentType()).isEqualTo("application/problem+json");
        JsonNode jsonNode = this.objectMapper.readTree(response.getContentAsString());
        Assertions.assertThat(jsonNode.propertyNames()).isSubsetOf("type", "status", "title", "detail", "instance");
        Assertions.assertThat(jsonNode.get("status").asInt()).isEqualTo(status);
        Assertions.assertThat(jsonNode.get("title").asString()).isEqualTo(title);
        Assertions.assertThat(jsonNode.get("detail").asString()).isEqualTo(detail);
    }

    private static StoredEndpointHealth stored(long token, EndpointHealth endpointHealth) {
        return new StoredEndpointHealth(endpointHealth.endpointHealthKey(), token, endpointHealth);
    }

    private static EndpointHealth healthy(EndpointHealthKey endpointHealthKey) {
        return EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.HEALTHY, EndpointHealthFixtures.FIRST_ATTEMPTED_AT, 0, 1, EndpointHealthFixtures.signals("S"));
    }

    private static EndpointHealth inconsistent(EndpointHealthKey endpointHealthKey) {
        return EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.UNHEALTHY, EndpointHealthFixtures.FIRST_ATTEMPTED_AT, 0, 1, EndpointHealthFixtures.signals("S"));
    }

    private static EndpointHealth degraded(List<EndpointHealthSignal> endpointHealthSignals) {
        return EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, endpointHealthSignals.size(), EndpointHealthState.DEGRADED, endpointHealthSignals.getLast().attemptedAt(), 1, 0, endpointHealthSignals);
    }
}
