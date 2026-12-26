package gregor.route;

import gregor.avro.ConfluentAvroValueReader;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.config.OfflineKafkaTest;
import gregor.entity.EndpointHealthFixtures;
import gregor.exception.InvalidWebhookEnvelopeException;
import gregor.repository.DeliveryAttemptRepository;
import gregor.service.AutomaticLifecycleService;
import gregor.service.EndpointCircuitBreakerService;
import gregor.service.EndpointHealthService;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.model.ProcessDefinition;
import org.apache.camel.test.spring.junit5.CamelSpringBootTest;
import org.apache.camel.test.spring.junit5.UseAdviceWith;
import org.apache.kafka.common.errors.InterruptException;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.util.Map;
import java.util.function.Consumer;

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
    private DeliveryAttemptRepository deliveryAttemptRepository;
    @MockitoBean
    private EndpointHealthService endpointHealthService;
    @MockitoBean
    private EndpointCircuitBreakerService endpointCircuitBreakerService;
    @MockitoBean
    private AutomaticLifecycleService automaticLifecycleService;

    private final KafkaManualCommit kafkaManualCommit = Mockito.mock(KafkaManualCommit.class);
    private final gregor.entity.DeliveryAttempt storedDeliveryAttempt = EndpointHealthFixtures.storedAttempt(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, EndpointHealthFixtures.signals("S").getFirst(), Map.of());
    private final byte[] valueBytes = {0, 0, 0, 0, 23, 1};
    private Consumer<Exchange> beforeCommit = _ -> {
    };

    @BeforeEach
    void startOnlyThePersistenceRoute() throws Exception {
        Mockito.when(this.deliveryAttemptRepository.insertIfAbsent(Mockito.any())).thenReturn(this.storedDeliveryAttempt);
        AdviceWith.adviceWith(this.camelContext, ROUTE_ID, false, advice -> {
            advice.replaceFromWith(INPUT);
            advice.weaveByType(ProcessDefinition.class).selectLast().before().process(exchange -> this.beforeCommit.accept(exchange));
        });
        this.camelContext.start();
        this.camelContext.getRouteController().startRoute(ROUTE_ID);
    }

    @Test
    void decodesPersistsProjectsAndEvaluatesTheBreakerAndLifecycleBeforeCommitting() {
        DeliveryAttempt deliveryAttempt = attempt(null);
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);

        this.send();

        InOrder inOrder = Mockito.inOrder(this.confluentAvroValueReader, this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
        inOrder.verify(this.confluentAvroValueReader).readDeliveryAttempt(this.valueBytes);
        inOrder.verify(this.deliveryAttemptRepository).insertIfAbsent(Mockito.any(gregor.entity.DeliveryAttempt.class));
        inOrder.verify(this.endpointHealthService).project(this.storedDeliveryAttempt);
        inOrder.verify(this.endpointCircuitBreakerService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.automaticLifecycleService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.kafkaManualCommit).commit();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsMissingOrWrongCommitBeforeDecodeAndPersistence(boolean wrongType) {
        Map<String, Object> headers = wrongType ? Map.of(KafkaConstants.MANUAL_COMMIT, "not a commit") : Map.of();

        Assertions.assertThatThrownBy(() -> this.producerTemplate.sendBodyAndHeaders(INPUT, this.valueBytes, headers)).hasRootCauseInstanceOf(IllegalStateException.class).hasRootCauseMessage("Delivery attempt Kafka manual commit is missing");
        Mockito.verifyNoInteractions(this.confluentAvroValueReader, this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
    }

    @Test
    void doesNotPersistOrCommitInvalidInput() {
        InvalidWebhookEnvelopeException exception = new InvalidWebhookEnvelopeException("Delivery attempt datum is malformed");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenThrow(exception);

        Assertions.assertThatThrownBy(this::send).hasRootCause(exception);
        Mockito.verifyNoInteractions(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
    }

    @Test
    void leavesInvalidDetailsUncommitted() {
        DeliveryFailureDetails deliveryFailureDetails = new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, "IOException");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(attempt(deliveryFailureDetails));

        Assertions.assertThatThrownBy(this::send).hasRootCauseInstanceOf(IllegalArgumentException.class).hasRootCauseMessage("Delivery attempt details are invalid");
        Mockito.verifyNoInteractions(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
    }

    @Test
    void doesNotCommitUnconfirmedPersistence() {
        DeliveryAttempt deliveryAttempt = attempt(null);
        IllegalStateException exception = new IllegalStateException("Delivery attempt persistence not confirmed");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);
        Mockito.doThrow(exception).when(this.deliveryAttemptRepository).insertIfAbsent(Mockito.any(gregor.entity.DeliveryAttempt.class));

        Assertions.assertThatThrownBy(this::send).hasRootCause(exception);
        Mockito.verifyNoInteractions(this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
    }

    @Test
    void doesNotCommitAnUnconfirmedHealthUpdate() {
        DeliveryAttempt deliveryAttempt = attempt(null);
        IllegalStateException exception = new IllegalStateException("Endpoint health persistence not confirmed");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);
        Mockito.doThrow(exception).when(this.endpointHealthService).project(this.storedDeliveryAttempt);

        Assertions.assertThatThrownBy(this::send).hasRootCause(exception);
        Mockito.verify(this.deliveryAttemptRepository).insertIfAbsent(Mockito.any(gregor.entity.DeliveryAttempt.class));
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
    }

    @Test
    void doesNotCommitAnUnconfirmedBreakerUpdate() {
        DeliveryAttempt deliveryAttempt = attempt(null);
        IllegalStateException exception = new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);
        Mockito.doThrow(exception).when(this.endpointCircuitBreakerService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);

        Assertions.assertThatThrownBy(this::send).hasRootCause(exception);
        Mockito.verify(this.endpointHealthService).project(this.storedDeliveryAttempt);
        Mockito.verifyNoInteractions(this.automaticLifecycleService, this.kafkaManualCommit);
    }

    @Test
    void doesNotCommitAnUnconfirmedLifecycleEvaluation() {
        IllegalStateException exception = new IllegalStateException("Endpoint lifecycle evaluation not confirmed");
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(attempt(null));
        Mockito.doThrow(exception).when(this.automaticLifecycleService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);

        Assertions.assertThatThrownBy(this::send).hasRootCause(exception);
        Mockito.verify(this.endpointCircuitBreakerService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);
        Mockito.verifyNoInteractions(this.kafkaManualCommit);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failsPersistenceCommitWhenTheIngressHandleIsRemovedOrReplaced(boolean wrongType) {
        DeliveryAttempt deliveryAttempt = attempt(null);
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);
        this.beforeCommit = exchange -> {
            if (wrongType) {
                exchange.getMessage().setHeader(KafkaConstants.MANUAL_COMMIT, "private header detail");
            } else {
                exchange.getMessage().removeHeader(KafkaConstants.MANUAL_COMMIT);
            }
        };

        Assertions.assertThatThrownBy(this::send).cause().isExactlyInstanceOf(IllegalStateException.class).hasMessage("Kafka persistence offset commit failed").hasNoCause();
        Mockito.verify(this.deliveryAttemptRepository).insertIfAbsent(Mockito.any(gregor.entity.DeliveryAttempt.class));
        Mockito.verifyNoInteractions(this.kafkaManualCommit);
    }

    @ParameterizedTest
    @CsvSource({"JAVA, true", "KAFKA, true", "OTHER, false"})
    void restoresInterruptAndSanitizesPersistenceCommitFailure(String fault, boolean expectedInterrupt) {
        DeliveryAttempt deliveryAttempt = attempt(null);
        Mockito.when(this.confluentAvroValueReader.readDeliveryAttempt(this.valueBytes)).thenReturn(deliveryAttempt);
        // Kafka's exception constructor sets the flag. Inject the type without setting it.
        Throwable interruption = switch (fault) {
            case "JAVA" -> new InterruptedException("private interrupt detail");
            case "KAFKA" -> Mockito.mock(InterruptException.class);
            default -> new IllegalArgumentException("private failure");
        };
        Mockito.doThrow(new IllegalStateException("private commit detail", interruption)).when(this.kafkaManualCommit).commit();

        Throwable failure;
        boolean interrupted;
        try {
            failure = Assertions.catchThrowable(this::send);
        } finally {
            interrupted = Thread.interrupted();
        }

        Assertions.assertThat(interrupted).isEqualTo(expectedInterrupt);
        Assertions.assertThat(failure).cause().isExactlyInstanceOf(IllegalStateException.class).hasMessage("Kafka persistence offset commit failed").hasNoCause();
        InOrder inOrder = Mockito.inOrder(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
        inOrder.verify(this.deliveryAttemptRepository).insertIfAbsent(Mockito.any(gregor.entity.DeliveryAttempt.class));
        inOrder.verify(this.endpointHealthService).project(this.storedDeliveryAttempt);
        inOrder.verify(this.endpointCircuitBreakerService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.automaticLifecycleService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.kafkaManualCommit).commit();
        Mockito.verifyNoMoreInteractions(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService, this.kafkaManualCommit);
    }

    private static DeliveryAttempt attempt(DeliveryFailureDetails deliveryFailureDetails) {
        return DeliveryAttemptFixtures.attempt(WebhookEnvelopeFixtures.ENDPOINT_ID, WebhookEnvelopeFixtures.EVENT_ID, 3, deliveryFailureDetails);
    }

    private void send() {
        this.producerTemplate.sendBodyAndHeader(INPUT, this.valueBytes, KafkaConstants.MANUAL_COMMIT, this.kafkaManualCommit);
    }
}
