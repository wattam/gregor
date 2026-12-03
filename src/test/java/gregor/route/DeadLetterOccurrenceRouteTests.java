package gregor.route;

import gregor.config.OfflineKafkaTest;
import gregor.exception.InvalidWebhookEnvelopeException;
import gregor.service.DeadLetterOccurrenceService;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.test.spring.junit5.CamelSpringBootTest;
import org.apache.camel.test.spring.junit5.UseAdviceWith;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.Map;

@UseAdviceWith
@OfflineKafkaTest
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class DeadLetterOccurrenceRouteTests {

    private static final String ROUTE_ID = "kafka:webhook-events-dead-letter?groupId=webhook-events-dead-letter";
    private static final String INPUT = "direct:dead-letter-occurrence-input";
    private static final long TIMESTAMP_MILLIS = 1_234L;

    @Autowired
    private CamelContext camelContext;
    @Autowired
    private ProducerTemplate producerTemplate;
    @MockitoBean
    private DeadLetterOccurrenceService deadLetterOccurrenceService;

    private final KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
    private final byte[] valueBytes = {0, 0, 0, 0, 17, 1};

    @BeforeEach
    void startOnlyTheStorageRoute() throws Exception {
        AdviceWith.adviceWith(this.camelContext, ROUTE_ID, false, adviceWithRouteBuilder -> adviceWithRouteBuilder.replaceFromWith(INPUT));
        this.camelContext.start();
        this.camelContext.getRouteController().startRoute(ROUTE_ID);
    }

    @Test
    void forwardsOnlyRawValueAndTimestampAndCommitsAfterPersistence() {
        this.producerTemplate.sendBodyAndHeaders(
                INPUT,
                this.valueBytes,
                Map.of(
                        KafkaConstants.MANUAL_COMMIT, this.kafkaManualCommit,
                        KafkaConstants.TIMESTAMP, TIMESTAMP_MILLIS,
                        KafkaConstants.HEADERS, new RecordHeaders().add("signing-secret", new byte[]{1})
                )
        );

        InOrder inOrder = Mockito.inOrder(this.deadLetterOccurrenceService, this.kafkaManualCommit);
        inOrder.verify(this.deadLetterOccurrenceService).persistKafkaRecord(Mockito.same(this.valueBytes), Mockito.eq(TIMESTAMP_MILLIS));
        inOrder.verify(this.kafkaManualCommit).commit();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsMissingOrWrongCommitBeforePersistence(boolean wrongType) {
        Map<String, Object> headers = wrongType ? Map.of(KafkaConstants.MANUAL_COMMIT, "not a commit") : Map.of();

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, this.valueBytes, headers)).hasRootCauseInstanceOf(IllegalStateException.class).hasRootCauseMessage("Dead-letter Kafka manual commit is missing");
        Mockito.verifyNoInteractions(this.deadLetterOccurrenceService, this.kafkaManualCommit);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void leavesDecodeAndWriteFailuresUnhandledWithoutCommit(boolean decodeFailure) {
        RuntimeException exception = decodeFailure ? new InvalidWebhookEnvelopeException("Webhook envelope datum is malformed") : new IllegalStateException("Dead-letter occurrence persistence not confirmed");
        Mockito.doThrow(exception).when(this.deadLetterOccurrenceService).persistKafkaRecord(this.valueBytes, TIMESTAMP_MILLIS);

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, this.valueBytes, Map.of(KafkaConstants.MANUAL_COMMIT, this.kafkaManualCommit, KafkaConstants.TIMESTAMP, TIMESTAMP_MILLIS))).hasRootCause(exception);
        Mockito.verifyNoInteractions(this.kafkaManualCommit);
    }
}
