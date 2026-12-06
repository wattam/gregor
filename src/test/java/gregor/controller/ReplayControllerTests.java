package gregor.controller;

import gregor.avro.WebhookEnvelopeCodec;
import gregor.component.WebhookEventPublisher;
import gregor.config.OfflineKafkaTest;
import gregor.controller.advice.ReplayControllerAdvice;
import gregor.dto.DeliveryKey;
import gregor.dto.StoredWebhookEnvelope;
import gregor.entity.DeadLetterOccurrence;
import gregor.exception.ReplayAdmissionException;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.repository.ReplayCommandRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@OfflineKafkaTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class ReplayControllerTests {

    private static final String REPLAY_PATH = "/api/dead-letter-occurrences/{occurrenceId}/replay";
    private static final UUID OCCURRENCE_ID = UUID.fromString("a8faed6a-4455-4677-8899-aabbccddeeff");
    private static final UUID EVENT_ID = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
    private static final String INVALID_DETAIL = "An occurrence UUID and an empty request body are required.";

    @Autowired
    private ReplayController replayController;
    @Autowired
    private ReplayControllerAdvice replayControllerAdvice;
    @Autowired
    private ObjectMapper objectMapper;
    @MockitoBean
    private DeadLetterOccurrenceRepository deadLetterOccurrenceRepository;
    @MockitoBean
    private ReplayCommandRepository replayCommandRepository;
    @MockitoBean
    private WebhookEnvelopeCodec webhookEnvelopeCodec;
    @MockitoBean
    private WebhookEventPublisher webhookEventPublisher;

    private MockMvc mockMvc;

    @BeforeEach
    void configureMvc() {
        this.mockMvc = MockMvcBuilders.standaloneSetup(this.replayController).setControllerAdvice(this.replayControllerAdvice).build();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "1-2-3-4-5",
            "not-a-uuid",
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaZ",
            " aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    })
    void rejectsNoncanonicalOccurrenceIdsWithoutLookup(String occurrenceId) throws Exception {
        MockHttpServletResponse response = this.mockMvc.perform(MockMvcRequestBuilders.post(REPLAY_PATH, occurrenceId)).andReturn().getResponse();

        this.assertProblem(response, 400, "Invalid request", INVALID_DETAIL);
        Mockito.verifyNoInteractions(this.deadLetterOccurrenceRepository, this.replayCommandRepository);
    }

    @ParameterizedTest
    @CsvSource({
            "application/json, {}",
            "text/plain, ' '",
            "application/octet-stream, bytes",
            ", {}"
    })
    void rejectsAnyBodyWithoutLookup(String contentType, String body) throws Exception {
        MockHttpServletRequestBuilder requestBuilder = MockMvcRequestBuilders.post(REPLAY_PATH, OCCURRENCE_ID).header("Transfer-Encoding", "chunked").content(body);
        if (Objects.nonNull(contentType)) {
            requestBuilder.contentType(contentType);
        }
        MockHttpServletResponse response = this.mockMvc.perform(requestBuilder).andReturn().getResponse();

        this.assertProblem(response, 400, "Invalid request", INVALID_DETAIL);
        Mockito.verifyNoInteractions(this.deadLetterOccurrenceRepository, this.replayCommandRepository);
    }

    @Test
    void rejectsARequestBodyReadFailureWithoutLookupOrPrivateDetails() throws Exception {
        InputStream inputStream = Mockito.mock(InputStream.class);
        Mockito.when(inputStream.read()).thenThrow(new IOException("private request detail"));

        ReplayAdmissionException replayAdmissionException = Assertions.catchThrowableOfType(ReplayAdmissionException.class, () -> this.replayController.replay(OCCURRENCE_ID.toString(), inputStream));

        Assertions.assertThat(replayAdmissionException).isNotNull();
        ProblemDetail problemDetail = this.replayControllerAdvice.handleReplayFailure(replayAdmissionException);
        Assertions.assertThat(problemDetail.getStatus()).isEqualTo(400);
        Assertions.assertThat(problemDetail.getDetail()).isEqualTo(INVALID_DETAIL);
        Mockito.verifyNoInteractions(this.deadLetterOccurrenceRepository, this.replayCommandRepository);
    }

    @Test
    void acceptsAnEmptyBodyWithACanonicalUppercaseIdAndReturnsOnlyTheAcknowledgementFields() throws Exception {
        DeadLetterOccurrence occurrence = retainedOccurrence();
        Mockito.when(this.deadLetterOccurrenceRepository.findById(OCCURRENCE_ID)).thenReturn(Optional.of(occurrence));
        Mockito.when(this.replayCommandRepository.admit(Mockito.eq(occurrence), Mockito.any(UUID.class), Mockito.eq(3))).thenReturn(ReplayCommandRepository.Admission.ACCEPTED);

        MockHttpServletResponse response = this.mockMvc.perform(MockMvcRequestBuilders.post(REPLAY_PATH, "A8FAED6A-4455-4677-8899-AABBCCDDEEFF").contentType(MediaType.APPLICATION_JSON)).andReturn().getResponse();

        ArgumentCaptor<UUID> replayCommandIdCaptor = ArgumentCaptor.forClass(UUID.class);
        Mockito.verify(this.replayCommandRepository).admit(Mockito.eq(occurrence), replayCommandIdCaptor.capture(), Mockito.eq(3));
        Assertions.assertThat(response.getStatus()).isEqualTo(202);
        JsonNode jsonNode = this.objectMapper.readTree(response.getContentAsString());
        Assertions.assertThat(jsonNode.size()).isEqualTo(2);
        Assertions.assertThat(jsonNode.get("eventId").asString()).isEqualTo("00112233-4455-6677-8899-aabbccddeeff");
        Assertions.assertThat(jsonNode.get("replayCommandId").asString()).isEqualTo(replayCommandIdCaptor.getValue().toString());
        Mockito.verifyNoInteractions(this.webhookEnvelopeCodec, this.webhookEventPublisher);
    }

    @ParameterizedTest
    @CsvSource({
            "ABSENT, 404, Occurrence not found, The dead-letter occurrence is unknown or expired.",
            "DISPLACED, 404, Occurrence not found, The dead-letter occurrence is unknown or expired.",
            "CONFLICT, 409, Replay already accepted, A replay was already accepted for this occurrence.",
            "UNCONFIRMED, 503, Replay admission unavailable, Replay admission could not be confirmed.",
            "LOOKUP_FAILED, 503, Replay admission unavailable, Replay admission could not be confirmed."
    })
    void returnsSanitizedFailuresForKnownAndUnknownStorageOutcomes(String outcome, int status, String title, String detail) throws Exception {
        DeadLetterOccurrence occurrence = retainedOccurrence();
        switch (outcome) {
            case "ABSENT" -> Mockito.when(this.deadLetterOccurrenceRepository.findById(OCCURRENCE_ID)).thenReturn(Optional.empty());
            case "LOOKUP_FAILED" -> Mockito.when(this.deadLetterOccurrenceRepository.findById(OCCURRENCE_ID)).thenThrow(new IllegalStateException("private storage detail"));
            default -> Mockito.when(this.deadLetterOccurrenceRepository.findById(OCCURRENCE_ID)).thenReturn(Optional.of(occurrence));
        }
        switch (outcome) {
            case "DISPLACED" -> Mockito.when(this.replayCommandRepository.admit(Mockito.eq(occurrence), Mockito.any(UUID.class), Mockito.eq(3))).thenReturn(ReplayCommandRepository.Admission.NOT_FOUND);
            case "CONFLICT" -> Mockito.when(this.replayCommandRepository.admit(Mockito.eq(occurrence), Mockito.any(UUID.class), Mockito.eq(3))).thenReturn(ReplayCommandRepository.Admission.CONFLICT);
            case "UNCONFIRMED" -> Mockito.when(this.replayCommandRepository.admit(Mockito.eq(occurrence), Mockito.any(UUID.class), Mockito.eq(3))).thenThrow(new IllegalStateException("private storage detail"));
            default -> {
            }
        }

        MockHttpServletResponse response = this.mockMvc.perform(MockMvcRequestBuilders.post(REPLAY_PATH, OCCURRENCE_ID)).andReturn().getResponse();

        this.assertProblem(response, status, title, detail);
        Assertions.assertThat(response.getContentAsString()).doesNotContain("private storage detail", "replayCommandId");
        Mockito.verify(this.deadLetterOccurrenceRepository).findById(OCCURRENCE_ID);
        Mockito.verifyNoMoreInteractions(this.deadLetterOccurrenceRepository);
        if (Objects.equals(outcome, "ABSENT") || Objects.equals(outcome, "LOOKUP_FAILED")) {
            Mockito.verifyNoInteractions(this.replayCommandRepository);
        }
    }

    private void assertProblem(MockHttpServletResponse response, int status, String title, String detail) throws Exception {
        Assertions.assertThat(response.getStatus()).isEqualTo(status);
        JsonNode jsonNode = this.objectMapper.readTree(response.getContentAsString());
        Assertions.assertThat(jsonNode.get("status").asInt()).isEqualTo(status);
        Assertions.assertThat(jsonNode.get("title").asString()).isEqualTo(title);
        Assertions.assertThat(jsonNode.get("detail").asString()).isEqualTo(detail);
    }

    private static DeadLetterOccurrence retainedOccurrence() {
        Instant timestamp = Instant.now();
        DeliveryKey deliveryKey = new DeliveryKey(new UUID(0, 1), EVENT_ID, new UUID(0, 2));
        return new DeadLetterOccurrence(OCCURRENCE_ID, deliveryKey, 2, new StoredWebhookEnvelope(17, new byte[]{0x7b, 0x7d}), 8, 180, true, timestamp, timestamp.plusSeconds(60));
    }
}
