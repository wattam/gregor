package gregor.route;

import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.DeliveryAttempt;
import gregor.config.OfflineKafkaTest;
import gregor.exception.InvalidWebhookEnvelopeException;
import gregor.service.DeliveryAttemptPersistenceService;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.test.spring.junit5.CamelSpringBootTest;
import org.apache.camel.test.spring.junit5.UseAdviceWith;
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
class DeliveryAttemptPersistenceRouteTests {

    private static final String ROUTE_ID = "kafka:persist-delivery-attempt?groupId=persist-delivery-attempt";
    private static final String INPUT = "direct:attempt-persistence-input";

    @Autowired
    private CamelContext camelContext;
    @Autowired
    private ProducerTemplate producerTemplate;
    @MockitoBean
    private ConfluentAvroValueReader confluentAvroValueReader;
    @MockitoBean
    private DeliveryAttemptPersistenceService deliveryAttemptPersistenceService;

    private final KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
    private final byte[] valueBytes = {0, 0, 0, 0, 23, 1};

    @BeforeEach
    void startOnlyThePersistenceRoute() throws Exception {
        AdviceWith.adviceWith(this.camelContext, ROUTE_ID, false, adviceWithRouteBuilder -> adviceWithRouteBuilder.replaceFromWith(INPUT));
        this.camelContext.start();
        this.camelContext.getRouteController().startRoute(ROUTE_ID);
    }

    @Test
    void decodesAndPersistsBeforeCommitting() {
        DeliveryAttempt deliveryAttempt = new DeliveryAttempt();
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);

        this.send();

        InOrder inOrder = Mockito.inOrder(this.confluentAvroValueReader, this.deliveryAttemptPersistenceService, this.kafkaManualCommit);
        inOrder.verify(this.confluentAvroValueReader).readDeliveryAttempt(this.valueBytes);
        inOrder.verify(this.deliveryAttemptPersistenceService).persist(deliveryAttempt);
        inOrder.verify(this.kafkaManualCommit).commit();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsMissingOrWrongCommitBeforeDecodeAndPersistence(boolean wrongType) {
        Map<String, Object> headers = wrongType ? Map.of(KafkaConstants.MANUAL_COMMIT, "not a commit") : Map.of();

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, this.valueBytes, headers))
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("Delivery attempt Kafka manual commit is missing");
        Mockito.verifyNoInteractions(this.confluentAvroValueReader, this.deliveryAttemptPersistenceService, this.kafkaManualCommit);
    }

    @Test
    void doesNotPersistOrCommitInvalidInput() {
        InvalidWebhookEnvelopeException exception = new InvalidWebhookEnvelopeException("Delivery attempt datum is malformed");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenThrow(exception);

        Assertions.assertThatThrownBy(this::send).hasRootCause(exception);
        Mockito.verifyNoInteractions(this.deliveryAttemptPersistenceService, this.kafkaManualCommit);
    }

    @Test
    void doesNotCommitUnconfirmedPersistence() {
        DeliveryAttempt deliveryAttempt = new DeliveryAttempt();
        IllegalStateException exception = new IllegalStateException("Delivery attempt persistence not confirmed");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);
        Mockito.doThrow(exception).when(this.deliveryAttemptPersistenceService).persist(deliveryAttempt);

        Assertions.assertThatThrownBy(this::send).hasRootCause(exception);
        Mockito.verifyNoInteractions(this.kafkaManualCommit);
    }

    private void send() {
        this.producerTemplate.sendBodyAndHeader(INPUT, this.valueBytes, KafkaConstants.MANUAL_COMMIT, this.kafkaManualCommit);
    }
}
