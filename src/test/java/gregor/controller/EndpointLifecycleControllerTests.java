package gregor.controller;

import gregor.config.OfflineKafkaTest;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import gregor.entity.StoredEndpointHealth;
import gregor.repository.EndpointHealthRepository;
import gregor.repository.EndpointLifecycleRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@OfflineKafkaTest
@SpringBootTest(properties = "gregor.webhook.lifecycle.writes-enabled=true")
class EndpointLifecycleControllerTests {

    private static final String RECORD_PATH = EndpointLifecycleHttpFixtures.RECORD_PATH;
    private static final String DISABLE_PATH = RECORD_PATH + "/disable";
    private static final String RE_ENABLE_PATH = RECORD_PATH + "/re-enable";
    private static final String JSON = "application/json";
    private static final String PRIVATE_TEXT = "private-submitted-text";
    private static final String VALID_BODY = EndpointLifecycleHttpFixtures.body(0L, PRIVATE_TEXT, PRIVATE_TEXT);
    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final EndpointLifecycleTransition DISABLED_ENDPOINT_LIFECYCLE_TRANSITION = EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED);

    @Autowired
    private WebApplicationContext webApplicationContext;
    @Autowired
    private ObjectMapper objectMapper;
    @MockitoBean
    private EndpointLifecycleRepository endpointLifecycleRepository;
    @MockitoBean
    private EndpointHealthRepository endpointHealthRepository;

    private MockMvc mockMvc;

    @BeforeEach
    void configureMvc() {
        this.mockMvc = MockMvcBuilders.webAppContextSetup(this.webApplicationContext).build();
    }

    @Test
    void inspectsAnEndpointWithoutLifecycleOrHealthRecords() throws Exception {
        this.assertJson(this.perform(MockMvcRequestBuilders.get(RECORD_PATH)), """
                {
                    "tenantId": "00000000-0000-0000-0000-000000000001",
                    "endpointId": "00000000-0000-0000-0000-000000000002",
                    "state": "ENABLED",
                    "revision": 0,
                    "recentFailuresStatus": "NO_RECORD",
                    "recentFailures": []
                }
                """);

        Mockito.verify(this.endpointLifecycleRepository, Mockito.never()).insertIfAbsent(Mockito.any());
    }

    @Test
    void inspectsTheLatestTransitionWithSanitizedRecentFailures() throws Exception {
        this.storeTransition();
        Mockito.when(this.endpointHealthRepository.findStoredByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(new StoredEndpointHealth(ENDPOINT_HEALTH_KEY, 7L, EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 2L, EndpointHealthState.DEGRADED, EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plusSeconds(60), 1, 0, EndpointHealthFixtures.signals("SF")))));

        this.assertJson(this.perform(MockMvcRequestBuilders.get(RECORD_PATH)), """
                {
                    "tenantId": "00000000-0000-0000-0000-000000000001",
                    "endpointId": "00000000-0000-0000-0000-000000000002",
                    "state": "MANUALLY_DISABLED",
                    "revision": 1,
                    "latestTransition": {
                        "transitionId": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                        "fromState": "ENABLED",
                        "actor": "alice",
                        "actorType": "OPERATOR",
                        "reason": "Receiver maintenance",
                        "transitionedAt": "2026-01-01T12:00:00Z"
                    },
                    "recentFailuresStatus": "AVAILABLE",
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
                """);
    }

    @Test
    void inspectsAnAutomaticDisablementWithItsSystemActorAndReason() throws Exception {
        String reason = "Sustained failure: 20 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z.";
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(new EndpointLifecycleTransition(ENDPOINT_HEALTH_KEY, 1L, EndpointLifecycleTransitionFixtures.TRANSITION_ID, EndpointLifecycleState.ENABLED, EndpointLifecycleState.AUTOMATICALLY_DISABLED, "gregor", EndpointLifecycleActorType.SYSTEM, reason, Instant.parse("2026-01-02T12:00:05Z"))));

        this.assertJson(this.perform(MockMvcRequestBuilders.get(RECORD_PATH)), """
                {
                    "tenantId": "00000000-0000-0000-0000-000000000001",
                    "endpointId": "00000000-0000-0000-0000-000000000002",
                    "state": "AUTOMATICALLY_DISABLED",
                    "revision": 1,
                    "latestTransition": {
                        "transitionId": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                        "fromState": "ENABLED",
                        "actor": "gregor",
                        "actorType": "SYSTEM",
                        "reason": "Sustained failure: 20 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z.",
                        "transitionedAt": "2026-01-02T12:00:05Z"
                    },
                    "recentFailuresStatus": "NO_RECORD",
                    "recentFailures": []
                }
                """);
    }

    @Test
    void inspectsTheTenNewestFailuresNewestFirst() throws Exception {
        Mockito.when(this.endpointHealthRepository.findStoredByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(new StoredEndpointHealth(ENDPOINT_HEALTH_KEY, 7L, EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 12L, EndpointHealthState.UNHEALTHY, EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plusSeconds(240), 12, 0, EndpointHealthFixtures.signals("F".repeat(12))))));

        JsonNode jsonNode = this.read(this.perform(MockMvcRequestBuilders.get(RECORD_PATH)));

        List<UUID> eventIds = jsonNode.get("recentFailures").valueStream().map(failureJsonNode -> UUID.fromString(failureJsonNode.get("eventId").asString())).toList();
        Assertions.assertThat(eventIds).hasSize(10).startsWith(new UUID(0L, 12L), new UUID(0L, 11L)).endsWith(new UUID(0L, 3L));
    }

    @Test
    void keepsLifecycleFieldsWhenHealthIsUnreadable() throws Exception {
        this.storeTransition();
        Mockito.when(this.endpointHealthRepository.findStoredByKey(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("private storage detail"));

        MockHttpServletResponse mockHttpServletResponse = this.perform(MockMvcRequestBuilders.get(RECORD_PATH));

        Assertions.assertThat(mockHttpServletResponse.getStatus()).isEqualTo(200);
        JsonNode jsonNode = this.read(mockHttpServletResponse);
        Assertions.assertThat(jsonNode.get("recentFailuresStatus").asString()).isEqualTo("UNAVAILABLE");
        Assertions.assertThat(jsonNode.get("recentFailures").isArray()).isTrue();
        Assertions.assertThat(jsonNode.get("recentFailures").size()).isZero();
        Assertions.assertThat(jsonNode.get("state").asString()).isEqualTo("MANUALLY_DISABLED");
        Assertions.assertThat(jsonNode.get("revision").asLong()).isEqualTo(1L);
    }

    @ParameterizedTest
    @CsvSource({"disable, ENABLED, MANUALLY_DISABLED", "re-enable, AUTOMATICALLY_DISABLED, RECOVERING"})
    void returnsAStoredTransitionWithTheExactTextAndNoFailureFields(String command, EndpointLifecycleState currentEndpointLifecycleState, String expectedState) throws Exception {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, currentEndpointLifecycleState)));
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenReturn(true);

        MockHttpServletResponse mockHttpServletResponse = this.perform(EndpointLifecycleHttpFixtures.command(RECORD_PATH + "/" + command, JSON, EndpointLifecycleHttpFixtures.body(1L, " bob ", " Wartung für 🚀 ")));

        ArgumentCaptor<EndpointLifecycleTransition> argumentCaptor = ArgumentCaptor.forClass(EndpointLifecycleTransition.class);
        Mockito.verify(this.endpointLifecycleRepository).insertIfAbsent(argumentCaptor.capture());
        this.assertJson(mockHttpServletResponse, """
                {
                    "tenantId": "00000000-0000-0000-0000-000000000001",
                    "endpointId": "00000000-0000-0000-0000-000000000002",
                    "state": "%s",
                    "revision": 2,
                    "latestTransition": {
                        "transitionId": "%s",
                        "fromState": "%s",
                        "actor": " bob ",
                        "actorType": "OPERATOR",
                        "reason": " Wartung für 🚀 ",
                        "transitionedAt": "%s"
                    }
                }
                """.formatted(expectedState, argumentCaptor.getValue().transitionId(), currentEndpointLifecycleState, argumentCaptor.getValue().transitionedAt()));
        Mockito.verifyNoInteractions(this.endpointHealthRepository);
    }

    @Test
    void returnsAnUnchangedStateWithoutALatestTransitionAtRevisionZero() throws Exception {
        this.assertJson(this.perform(EndpointLifecycleHttpFixtures.command(RE_ENABLE_PATH, JSON, VALID_BODY)), """
                {
                    "tenantId": "00000000-0000-0000-0000-000000000001",
                    "endpointId": "00000000-0000-0000-0000-000000000002",
                    "state": "ENABLED",
                    "revision": 0
                }
                """);

        Mockito.verify(this.endpointLifecycleRepository, Mockito.never()).insertIfAbsent(Mockito.any());
    }

    @ParameterizedTest
    @ValueSource(strings = {"application/json;charset=UTF-8", "application/json;charset=UTF-16", "APPLICATION/JSON", "application/json;profile=test"})
    void readsTheBodyAsUtf8ForEveryParsedJsonContentType(String contentType) throws Exception {
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenReturn(true);

        MockHttpServletResponse mockHttpServletResponse = this.perform(EndpointLifecycleHttpFixtures.command(DISABLE_PATH, contentType, EndpointLifecycleHttpFixtures.body(0L, "bob", "Wartung für 🚀")));

        Assertions.assertThat(mockHttpServletResponse.getStatus()).isEqualTo(200);
        Assertions.assertThat(this.read(mockHttpServletResponse).get("latestTransition").get("reason").asString()).isEqualTo("Wartung für 🚀");
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"not a type", "text/plain", "application/x-www-form-urlencoded", "application/vnd.test+json", "application/json;charset=bogus", "application/json;foo"})
    void rejectsOtherAndUnparseableContentTypesUnlessTheBodyIsEmpty(String contentType) throws Exception {
        for (String path : List.of(DISABLE_PATH, RE_ENABLE_PATH)) {
            this.assertProblem(this.perform(EndpointLifecycleHttpFixtures.command(path, contentType, VALID_BODY)), 415, "Unsupported media type", EndpointLifecycleHttpFixtures.UNSUPPORTED_MEDIA_TYPE_DETAIL);
            this.assertInvalid(EndpointLifecycleHttpFixtures.command(path, contentType, ""));
        }
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository);
    }

    // EndpointLifecycleRequestParserTests covers each invalid form.
    @ParameterizedTest
    @ValueSource(strings = {"", "{", "{\"expectedRevision\":\"1\",\"actor\":\"private-submitted-text\",\"reason\":\"private-submitted-text\"}", "{\"expectedRevision\":0,\"actor\":\"private-submitted-text\",\"reason\":\"private-submitted-text\",\"actorType\":\"SYSTEM\"}"})
    void rejectsInvalidBodiesWithoutStorageAccess(String body) throws Exception {
        this.assertInvalid(EndpointLifecycleHttpFixtures.command(DISABLE_PATH, JSON, body));
        this.assertInvalid(EndpointLifecycleHttpFixtures.command(RE_ENABLE_PATH, JSON, body));
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository);
    }

    @ParameterizedTest
    @ValueSource(strings = {"1-2-3-4-5", "private-submitted-text", "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaZ"})
    void rejectsNoncanonicalIdsWithoutStorageAccess(String id) throws Exception {
        for (String ids : List.of(id + "/" + ENDPOINT_HEALTH_KEY.endpointId(), ENDPOINT_HEALTH_KEY.tenantId() + "/" + id)) {
            String path = "/api/endpoint-lifecycle/" + ids;
            this.assertInvalid(MockMvcRequestBuilders.get(path));
            this.assertInvalid(EndpointLifecycleHttpFixtures.command(path + "/disable", JSON, VALID_BODY));
            this.assertInvalid(EndpointLifecycleHttpFixtures.command(path + "/re-enable", JSON, VALID_BODY));
        }
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository, this.endpointHealthRepository);
    }

    @Test
    void acceptsUppercaseIdsForInspectionAndCommands() throws Exception {
        UUID canonicalId = UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        String path = "/api/endpoint-lifecycle/AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA/AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA";

        Assertions.assertThat(this.perform(MockMvcRequestBuilders.get(path)).getStatus()).isEqualTo(200);
        Assertions.assertThat(this.perform(EndpointLifecycleHttpFixtures.command(path + "/re-enable", JSON, VALID_BODY)).getStatus()).isEqualTo(200);

        Mockito.verify(this.endpointLifecycleRepository, Mockito.times(2)).findLatest(new EndpointHealthKey(canonicalId, canonicalId));
    }

    @Test
    void reportsARevisionConflict() throws Exception {
        this.storeTransition();

        this.assertProblem(this.perform(EndpointLifecycleHttpFixtures.command(DISABLE_PATH, JSON, VALID_BODY)), 409, "Revision conflict", "The expected revision is not the current revision.");
    }

    @Test
    void reportsUnreadableLifecycleStateForEveryOperationWithoutPrivateDetails() throws Exception {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenThrow(new IllegalStateException("private storage detail"));

        for (MockHttpServletRequestBuilder mockHttpServletRequestBuilder : List.of(MockMvcRequestBuilders.get(RECORD_PATH), EndpointLifecycleHttpFixtures.command(DISABLE_PATH, JSON, VALID_BODY), EndpointLifecycleHttpFixtures.command(RE_ENABLE_PATH, JSON, VALID_BODY))) {
            this.assertProblem(this.perform(mockHttpServletRequestBuilder), 503, "Endpoint lifecycle unavailable", "Endpoint lifecycle state could not be read or confirmed.");
        }
    }

    // The invalid path, content type and body show that the Accept check comes first.
    @Test
    void rejectsAnUnacceptableResponseTypeBeforeEveryOtherCommandCheck() throws Exception {
        for (String command : List.of("/disable", "/re-enable")) {
            Assertions.assertThat(this.perform(EndpointLifecycleHttpFixtures.command(RECORD_PATH + command, JSON, VALID_BODY).header(HttpHeaders.ACCEPT, "text/plain")).getStatus()).isEqualTo(406);
            Assertions.assertThat(this.perform(EndpointLifecycleHttpFixtures.command("/api/endpoint-lifecycle/invalid/invalid" + command, "text/plain", "{").header(HttpHeaders.ACCEPT, "text/plain")).getStatus()).isEqualTo(406);
        }
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/disable", "/re-enable"})
    void checksThePathBeforeTheContentTypeAndTheContentTypeBeforeTheBodyContent(String command) throws Exception {
        this.assertInvalid(EndpointLifecycleHttpFixtures.command("/api/endpoint-lifecycle/invalid/invalid" + command, "text/plain", VALID_BODY));
        this.assertProblem(this.perform(EndpointLifecycleHttpFixtures.command(RECORD_PATH + command, "text/plain", "{")), 415, "Unsupported media type", EndpointLifecycleHttpFixtures.UNSUPPORTED_MEDIA_TYPE_DETAIL);
        Mockito.verifyNoInteractions(this.endpointLifecycleRepository);
    }

    private void storeTransition() {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(DISABLED_ENDPOINT_LIFECYCLE_TRANSITION));
    }

    private MockHttpServletResponse perform(MockHttpServletRequestBuilder mockHttpServletRequestBuilder) throws Exception {
        return this.mockMvc.perform(mockHttpServletRequestBuilder).andReturn().getResponse();
    }

    private JsonNode read(MockHttpServletResponse mockHttpServletResponse) {
        return this.objectMapper.readTree(mockHttpServletResponse.getContentAsByteArray());
    }

    private void assertJson(MockHttpServletResponse mockHttpServletResponse, String expectedJson) {
        Assertions.assertThat(mockHttpServletResponse.getStatus()).isEqualTo(200);
        Assertions.assertThat(this.read(mockHttpServletResponse)).isEqualTo(this.objectMapper.readTree(expectedJson));
    }

    private void assertInvalid(MockHttpServletRequestBuilder mockHttpServletRequestBuilder) throws Exception {
        this.assertProblem(this.perform(mockHttpServletRequestBuilder), 400, "Invalid request", EndpointLifecycleHttpFixtures.INVALID_REQUEST_DETAIL);
    }

    private void assertProblem(MockHttpServletResponse mockHttpServletResponse, int status, String title, String detail) throws Exception {
        EndpointLifecycleHttpFixtures.assertProblem(this.objectMapper, mockHttpServletResponse, status, title, detail);
        Assertions.assertThat(mockHttpServletResponse.getContentAsString()).doesNotContain(PRIVATE_TEXT, "private storage detail");
    }
}
