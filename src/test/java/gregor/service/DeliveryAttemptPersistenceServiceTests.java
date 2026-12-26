package gregor.service;

import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.dto.DeliveryOutcome;
import gregor.entity.DeliveryAttemptKey;
import gregor.entity.EndpointHealthFixtures;
import gregor.repository.DeliveryAttemptRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

class DeliveryAttemptPersistenceServiceTests {

    private static final UUID ATTEMPT_ID = UUID.fromString("00000000-0000-0000-0000-000000000020");
    private static final UUID EVENT_ID = UUID.fromString("00000000-0000-0000-0000-000000000010");

    private final DeliveryAttemptRepository deliveryAttemptRepository = Mockito.mock(DeliveryAttemptRepository.class);
    private final EndpointHealthService endpointHealthService = Mockito.mock(EndpointHealthService.class);
    private final EndpointCircuitBreakerService endpointCircuitBreakerService = Mockito.mock(EndpointCircuitBreakerService.class);
    private final AutomaticLifecycleService automaticLifecycleService = Mockito.mock(AutomaticLifecycleService.class);
    private final DeliveryAttemptPersistenceService deliveryAttemptPersistenceService = new DeliveryAttemptPersistenceService(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService);

    @ParameterizedTest
    @MethodSource("validDetails")
    void mapsTypedAuditFieldsIncludingNullStatus(DeliveryFailureDetails deliveryFailureDetails, Map<String, String> expectedDetails) {
        DeliveryAttempt deliveryAttempt = DeliveryAttempt.newBuilder(DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, deliveryFailureDetails)).setRetryCount(0).build();
        Mockito.when(this.deliveryAttemptRepository.insertIfAbsent(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0));
        this.deliveryAttemptPersistenceService.persist(deliveryAttempt);

        ArgumentCaptor<gregor.entity.DeliveryAttempt> deliveryAttemptCaptor = ArgumentCaptor.forClass(gregor.entity.DeliveryAttempt.class);
        Mockito.verify(this.deliveryAttemptRepository).insertIfAbsent(deliveryAttemptCaptor.capture());
        this.assertAudit(deliveryAttemptCaptor.getValue(), expectedDetails);
    }

    private static Stream<Arguments> validDetails() {
        String maximumName = "$_9" + "a".repeat(125);
        return Stream.of(Arguments.of(null, Map.of()), Arguments.of(new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null), Map.of("type", "HTTP_FAILURE")), Arguments.of(new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, null), Map.of("type", "TIMEOUT", "message", "Webhook request timed out.")), Arguments.of(new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, "HttpTimeoutException"), Map.of("type", "TIMEOUT", "exceptionClass", "HttpTimeoutException", "message", "Webhook request timed out.")), Arguments.of(new DeliveryFailureDetails(DeliveryFailureType.INVALID_RESPONSE, "_"), Map.of("type", "INVALID_RESPONSE", "exceptionClass", "_", "message", "Webhook response was invalid.")), Arguments.of(new DeliveryFailureDetails(DeliveryFailureType.INVALID_RESPONSE, null), Map.of("type", "INVALID_RESPONSE", "message", "Webhook response was invalid.")), Arguments.of(new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, maximumName), Map.of("type", "CONNECTION_FAILURE", "exceptionClass", maximumName, "message", "Webhook connection failed.")), Arguments.of(new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, null), Map.of("type", "CONNECTION_FAILURE", "message", "Webhook connection failed.")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"attemptId", "eventId", "tenantId", "endpointId"})
    void rejectsInvalidIdsWithoutEchoingTheInputOrWriting(String fieldName) {
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, null);
        deliveryAttempt.put(DeliveryAttempt.getClassSchema().getField(fieldName).pos(), "1-2-3-4-5");

        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> this.deliveryAttemptPersistenceService.persist(deliveryAttempt)).withMessage("Delivery attempt IDs must be UUIDs").withNoCause();
        Mockito.verifyNoInteractions(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService);
    }

    @ParameterizedTest
    @MethodSource("invalidDetails")
    void rejectsInvalidDetailsWithoutWritingOrLeakingInput(DeliveryFailureDetails deliveryFailureDetails) {
        DeliveryAttempt deliveryAttempt = DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, deliveryFailureDetails);

        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> this.deliveryAttemptPersistenceService.persist(deliveryAttempt)).withMessage("Delivery attempt details are invalid").withNoCause();
        Mockito.verifyNoInteractions(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService);
    }

    private static Stream<DeliveryFailureDetails> invalidDetails() {
        return Stream.of(new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, "Foo.Bar"), new DeliveryFailureDetails(DeliveryFailureType.TIMEOUT, ""), new DeliveryFailureDetails(DeliveryFailureType.INVALID_RESPONSE, "1Bad"), new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "Café"), new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "X".repeat(129)), new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, "IOException"), new DeliveryFailureDetails());
    }

    @Test
    void projectsTheStoredRowThenEvaluatesTheBreakerThenTheLifecycle() {
        gregor.entity.DeliveryAttempt storedDeliveryAttempt = storedAttempt();
        Mockito.when(this.deliveryAttemptRepository.insertIfAbsent(Mockito.any())).thenReturn(storedDeliveryAttempt);

        this.deliveryAttemptPersistenceService.persist(DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, null));

        InOrder inOrder = Mockito.inOrder(this.deliveryAttemptRepository, this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService);
        inOrder.verify(this.deliveryAttemptRepository).insertIfAbsent(Mockito.any());
        inOrder.verify(this.endpointHealthService).project(Mockito.same(storedDeliveryAttempt));
        inOrder.verify(this.endpointCircuitBreakerService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.automaticLifecycleService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);
        inOrder.verifyNoMoreInteractions();
    }

    @Test
    void doesNotProjectOrEvaluateAnUnconfirmedAudit() {
        IllegalStateException exception = new IllegalStateException("Delivery attempt persistence not confirmed");
        Mockito.when(this.deliveryAttemptRepository.insertIfAbsent(Mockito.any())).thenThrow(exception);

        Assertions.assertThatThrownBy(() -> this.deliveryAttemptPersistenceService.persist(DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, null))).isSameAs(exception);
        Mockito.verifyNoInteractions(this.endpointHealthService, this.endpointCircuitBreakerService, this.automaticLifecycleService);
    }

    @Test
    void propagatesAnUnconfirmedHealthUpdateWithoutLaterSteps() {
        IllegalStateException exception = new IllegalStateException("Endpoint health persistence not confirmed");
        gregor.entity.DeliveryAttempt storedDeliveryAttempt = storedAttempt();
        Mockito.when(this.deliveryAttemptRepository.insertIfAbsent(Mockito.any())).thenReturn(storedDeliveryAttempt);
        Mockito.doThrow(exception).when(this.endpointHealthService).project(storedDeliveryAttempt);

        Assertions.assertThatThrownBy(() -> this.deliveryAttemptPersistenceService.persist(DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, null))).isSameAs(exception);
        Mockito.verifyNoInteractions(this.endpointCircuitBreakerService, this.automaticLifecycleService);
    }

    @Test
    void propagatesAnUnconfirmedBreakerUpdateWithoutEvaluatingTheLifecycle() {
        IllegalStateException exception = new IllegalStateException("Endpoint circuit breaker persistence not confirmed");
        Mockito.when(this.deliveryAttemptRepository.insertIfAbsent(Mockito.any())).thenReturn(storedAttempt());
        Mockito.doThrow(exception).when(this.endpointCircuitBreakerService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);

        Assertions.assertThatThrownBy(() -> this.deliveryAttemptPersistenceService.persist(DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, null))).isSameAs(exception);
        Mockito.verifyNoInteractions(this.automaticLifecycleService);
    }

    @Test
    void propagatesAnUnconfirmedLifecycleEvaluation() {
        IllegalStateException exception = new IllegalStateException("Endpoint lifecycle evaluation not confirmed");
        Mockito.when(this.deliveryAttemptRepository.insertIfAbsent(Mockito.any())).thenReturn(storedAttempt());
        Mockito.doThrow(exception).when(this.automaticLifecycleService).evaluate(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY);

        Assertions.assertThatThrownBy(() -> this.deliveryAttemptPersistenceService.persist(DeliveryAttemptFixtures.attempt(ATTEMPT_ID.toString(), EVENT_ID.toString(), 3, null))).isSameAs(exception);
    }

    private static gregor.entity.DeliveryAttempt storedAttempt() {
        return EndpointHealthFixtures.storedAttempt(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, EndpointHealthFixtures.signals("S").getFirst(), Map.of());
    }

    private void assertAudit(gregor.entity.DeliveryAttempt mappedDeliveryAttempt, Map<String, String> expectedDetails) {
        Assertions.assertThat(mappedDeliveryAttempt).isEqualTo(new gregor.entity.DeliveryAttempt(new DeliveryAttemptKey(UUID.fromString("00000000-0000-0000-0000-000000000001"), EVENT_ID, UUID.fromString("00000000-0000-0000-0000-000000000002"), 1, 3), ATTEMPT_ID, "delivery.test", DeliveryOutcome.RETRYABLE_FAILURE, null, 25L, Instant.parse("2026-01-01T12:00:00.123Z"), expectedDetails, 0, 2, true));
        Assertions.assertThatThrownBy(() -> mappedDeliveryAttempt.details().put("type", "CONNECTION_FAILURE")).isInstanceOf(UnsupportedOperationException.class);
    }
}
