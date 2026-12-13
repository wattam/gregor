package gregor.service;

import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.WebhookEvent;
import gregor.component.RestComponent;
import gregor.component.WebhookEventPublisher;
import gregor.config.WebhookPropertiesFixtures;
import gregor.config.properties.KafkaConsumerProperties;
import gregor.config.properties.WebhookProperties;
import gregor.dto.DeliveryAttemptResult;
import gregor.dto.DeliveryOutcome;
import gregor.dto.EventIngestRequest;
import gregor.dto.RetryPublication;
import gregor.dto.WebhookRouteMessage;
import gregor.exception.EligibilityWaitInterruptedException;
import gregor.exception.EventPublicationException;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.kafka.common.errors.InterruptException;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

class WebhookServiceTests {

    private static final KafkaConsumerProperties KAFKA_CONSUMER_PROPERTIES = new KafkaConsumerProperties(4_500_000);

    @Test
    void sendsTheWebhookAndAdvancesTheEnvelopeDeliveryAttemptCount() {
        RestComponent restComponent = Mockito.mock(RestComponent.class);
        WebhookService webhookService = new WebhookService(
                restComponent,
                new ObjectMapper(),
                WebhookPropertiesFixtures.create(),
                KAFKA_CONSUMER_PROPERTIES,
                new WebhookEventPublisher(Mockito.mock(ProducerTemplate.class)),
                Clock.systemUTC()
        );
        WebhookEvent webhookEvent = event(2, 1, 3);
        DeliveryAttemptResult deliveryAttemptResult = new DeliveryAttemptResult(DeliveryOutcome.SUCCEEDED, 204, 1L, Instant.EPOCH, Instant.EPOCH.plusSeconds(2), null);
        WebhookRouteMessage inputWebhookRouteMessage = new WebhookRouteMessage(webhookEvent, null);
        Mockito.when(restComponent.sendWebhook(webhookEvent)).thenReturn(deliveryAttemptResult);

        WebhookRouteMessage outputWebhookRouteMessage = webhookService.sendWebhookEvent(inputWebhookRouteMessage);

        Assertions.assertThat(outputWebhookRouteMessage).isEqualTo(new WebhookRouteMessage(event(3, 1, 3), deliveryAttemptResult));
        Assertions.assertThat(webhookEvent.getDeliveryAttemptCount()).isEqualTo(2);
        Mockito.verify(restComponent).sendWebhook(webhookEvent);
    }

    @Test
    void createsACompleteAttemptWithoutSensitiveEventData() {
        ObjectMapper objectMapper = new ObjectMapper();
        WebhookService webhookService = service(objectMapper);
        WebhookEvent webhookEvent = event(2, 5, 3);
        DeliveryAttemptResult deliveryAttemptResult = new DeliveryAttemptResult(
                DeliveryOutcome.RETRYABLE_FAILURE,
                503,
                37L,
                Instant.parse("2026-07-10T12:00:00Z"),
                Instant.parse("2026-07-10T12:00:02Z"),
                new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null)
        );

        WebhookRouteMessage inputWebhookRouteMessage = new WebhookRouteMessage(webhookEvent, deliveryAttemptResult);

        DeliveryAttempt deliveryAttempt = webhookService.createAttempt(inputWebhookRouteMessage);

        Assertions.assertThat(deliveryAttempt.getEventId()).isEqualTo("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
        Assertions.assertThat(deliveryAttempt.getTenantId()).isEqualTo("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
        Assertions.assertThat(deliveryAttempt.getEndpointId()).isEqualTo("cccccccc-cccc-cccc-cccc-cccccccccccc");
        Assertions.assertThat(deliveryAttempt.getEventType()).isEqualTo("order.created");
        Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(2);
        Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(gregor.avro.DeliveryOutcome.RETRYABLE_FAILURE);
        Assertions.assertThat(deliveryAttempt.getHttpStatus()).isEqualTo(503);
        Assertions.assertThat(deliveryAttempt.getLatencyMs()).isEqualTo(37L);
        Assertions.assertThat(deliveryAttempt.getAttemptedAt()).isEqualTo(Instant.parse("2026-07-10T12:00:00Z"));
        Assertions.assertThat(deliveryAttempt.getRetryCount()).isEqualTo(5);
        Assertions.assertThat(deliveryAttempt.getReplayCount()).isEqualTo(3);
        Assertions.assertThat(deliveryAttempt.getDeadLettered()).isTrue();
        Assertions.assertThat(deliveryAttempt.getDetails()).isEqualTo(new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null));
    }

    @Test
    void preservesMaximumLengthTransportDetails() {
        WebhookService webhookService = service(new ObjectMapper());
        DeliveryAttemptResult deliveryAttemptResult = new DeliveryAttemptResult(
                DeliveryOutcome.RETRYABLE_FAILURE,
                null,
                1L,
                Instant.EPOCH,
                Instant.EPOCH,
                new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "X".repeat(128))
        );

        DeliveryAttempt deliveryAttempt = webhookService.createAttempt(new WebhookRouteMessage(event(1), deliveryAttemptResult));

        Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(gregor.avro.DeliveryOutcome.RETRYABLE_FAILURE);
        Assertions.assertThat(deliveryAttempt.getHttpStatus()).isNull();
        Assertions.assertThat(deliveryAttempt.getDetails()).isEqualTo(new DeliveryFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, "X".repeat(128)));
    }

    @ParameterizedTest
    @CsvSource({"SUCCEEDED, 204, SUCCEEDED", "RETRYABLE_FAILURE, , RETRYABLE_FAILURE", "PERMANENT_FAILURE, 400, PERMANENT_FAILURE"})
    void mapsOutcomesAndAssignsDistinctIdsToRepeatedAttempts(DeliveryOutcome deliveryOutcome, Integer httpStatus, gregor.avro.DeliveryOutcome expectedDeliveryOutcome) {
        WebhookService webhookService = service(new ObjectMapper());
        DeliveryAttemptResult deliveryAttemptResult = new DeliveryAttemptResult(deliveryOutcome, httpStatus, 1L, Instant.EPOCH, Instant.EPOCH, null);
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(event(1), deliveryAttemptResult);

        DeliveryAttempt firstDeliveryAttempt = webhookService.createAttempt(webhookRouteMessage);
        DeliveryAttempt repeatedDeliveryAttempt = webhookService.createAttempt(webhookRouteMessage);

        Assertions.assertThat(firstDeliveryAttempt.getOutcome()).isEqualTo(expectedDeliveryOutcome);
        Assertions.assertThat(firstDeliveryAttempt.getHttpStatus()).isEqualTo(httpStatus);
        Assertions.assertThat(UUID.fromString(firstDeliveryAttempt.getAttemptId())).isNotEqualTo(UUID.fromString(repeatedDeliveryAttempt.getAttemptId()));
    }

    @ParameterizedTest
    @CsvSource({"0, 1, webhook-events-retry-1m, 2026-07-10T12:01:02.123Z", "1, 2, webhook-events-retry-10m, 2026-07-10T12:10:02.123Z", "2, 3, webhook-events-retry-1h, 2026-07-10T13:00:02.123Z"})
    void plansEachTierFromHttpCompletionPreservingTheEnvelope(int retryCount, int successorCount, String topic, Instant eligibility) {
        Clock clock = Clock.fixed(Instant.parse("2026-07-10T12:00:10Z"), ZoneOffset.UTC);
        WebhookService webhookService = webhookService(new ObjectMapper(), WebhookPropertiesFixtures.create(4), Mockito.mock(ProducerTemplate.class), clock);
        Instant previousEligibility = Instant.parse("2026-07-10T11:55:00Z");
        byte[] payloadBytes = {0, -1, 10, 32};
        WebhookEvent inputWebhookEvent = WebhookEvent.newBuilder(webhookEvent(2, retryCount, 5, previousEligibility)).setPayload(ByteBuffer.wrap(payloadBytes.clone())).build();
        WebhookEvent expectedWebhookEvent = WebhookEvent.newBuilder(inputWebhookEvent).setRetryCount(successorCount).setNextEligibleAt(eligibility).build();

        Assertions.assertThat(webhookService.planRetry(new WebhookRouteMessage(inputWebhookEvent, retryableResult()))).contains(new RetryPublication(topic, expectedWebhookEvent));
        Assertions.assertThat(inputWebhookEvent.getRetryCount()).isEqualTo(retryCount);
        Assertions.assertThat(inputWebhookEvent.getNextEligibleAt()).isEqualTo(previousEligibility);
        Assertions.assertThat(inputWebhookEvent.getPayload()).isEqualTo(ByteBuffer.wrap(payloadBytes));
    }

    @ParameterizedTest
    @CsvSource({"TIMEOUT, 4, false", "TIMEOUT, 2, false", "CONNECTION_FAILURE, 2, false", "INVALID_RESPONSE, 2, false", "TIMEOUT, 1, true", "CONNECTION_FAILURE, 1, true", "INVALID_RESPONSE, 1, true"})
    void appliesTheAttemptBudgetToTransportFailuresWithoutAnHttpStatus(DeliveryFailureType deliveryFailureType, int maximumAttempts, boolean terminal) {
        WebhookService webhookService = service(new ObjectMapper(), WebhookPropertiesFixtures.create(maximumAttempts));
        WebhookEvent inputWebhookEvent = event(1);
        DeliveryAttemptResult deliveryAttemptResult = new DeliveryAttemptResult(
                DeliveryOutcome.RETRYABLE_FAILURE,
                null,
                1_000L,
                Instant.parse("2026-07-10T11:59:59Z"),
                Instant.parse("2026-07-10T12:00:00Z"),
                new DeliveryFailureDetails(deliveryFailureType, null)
        );
        WebhookEvent expectedWebhookEvent = webhookEvent(1, 1, 0, Instant.parse("2026-07-10T12:01:00Z"));

        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(inputWebhookEvent, deliveryAttemptResult);
        Assertions.assertThat(webhookService.requiresDeadLetter(webhookRouteMessage)).isEqualTo(terminal);
        if (terminal) {
            Assertions.assertThat(webhookService.planRetry(webhookRouteMessage)).isEmpty();
        } else {
            Assertions.assertThat(webhookService.planRetry(webhookRouteMessage)).contains(new RetryPublication("webhook-events-retry-1m", expectedWebhookEvent));
        }
        DeliveryAttempt deliveryAttempt = webhookService.createAttempt(webhookRouteMessage);
        Assertions.assertThat(deliveryAttempt.getDetails()).isEqualTo(new DeliveryFailureDetails(deliveryFailureType, null));
        Assertions.assertThat(deliveryAttempt.getDeadLettered()).isEqualTo(terminal);
        Assertions.assertThat(deliveryAttempt.getOutcome()).isEqualTo(gregor.avro.DeliveryOutcome.RETRYABLE_FAILURE);
        Assertions.assertThat(deliveryAttempt.getHttpStatus()).isNull();
    }

    @ParameterizedTest
    @CsvSource({
            "3, RETRYABLE_FAILURE, 503, 3, 0, true",
            "4, SUCCEEDED, 204, 2, 0, false",
            "4, SUCCEEDED, 204, 4, 3, false",
            "4, PERMANENT_FAILURE, 400, 1, 0, true",
            "4, PERMANENT_FAILURE, 400, 2, 1, true",
            "4, PERMANENT_FAILURE, 400, 3, 2, true",
            "4, PERMANENT_FAILURE, 400, 4, 3, true",
            "4, RETRYABLE_FAILURE, 503, 2, 3, true",
            "4, RETRYABLE_FAILURE, 503, 2, 7, true",
            "4, RETRYABLE_FAILURE, 503, 2, 2147483647, true"
    })
    void distinguishesSuccessFromFailuresWithoutASuccessor(int maximumAttempts, DeliveryOutcome deliveryOutcome, int httpStatus, int attempt, int retries, boolean terminal) {
        WebhookService webhookService = service(new ObjectMapper(), WebhookPropertiesFixtures.create(maximumAttempts));
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(event(attempt, retries, 0), new DeliveryAttemptResult(deliveryOutcome, httpStatus, 1L, Instant.EPOCH, Instant.EPOCH, null));

        Assertions.assertThat(webhookService.planRetry(webhookRouteMessage)).isEmpty();
        Assertions.assertThat(webhookService.requiresDeadLetter(webhookRouteMessage)).isEqualTo(terminal);
    }

    @ParameterizedTest
    @CsvSource({"4, 0", "2, -1"})
    void plansNoRetryWithACountBeyondTheBudgetOrANegativeRetryCount(int attempt, int retries) {
        WebhookService webhookService = service(new ObjectMapper(), WebhookPropertiesFixtures.create(3));
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(event(attempt, retries, 0), retryableResult());

        Assertions.assertThat(webhookService.planRetry(webhookRouteMessage)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4})
    void flagsOnlyTheLastAttemptInEachConfiguredRetryChain(int maximumAttempts) {
        RestComponent restComponent = Mockito.mock(RestComponent.class);
        Mockito.when(restComponent.sendWebhook(Mockito.any())).thenReturn(retryableResult());
        WebhookService webhookService = new WebhookService(
                restComponent,
                new ObjectMapper(),
                WebhookPropertiesFixtures.create(maximumAttempts),
                KAFKA_CONSUMER_PROPERTIES,
                new WebhookEventPublisher(Mockito.mock(ProducerTemplate.class)),
                Clock.systemUTC()
        );
        List<String> retryTopics = List.of("webhook-events-retry-1m", "webhook-events-retry-10m", "webhook-events-retry-1h");
        WebhookEvent webhookEvent = event();
        for (int attempt = 1; attempt <= maximumAttempts; attempt++) {
            WebhookRouteMessage webhookRouteMessage = webhookService.sendWebhookEvent(webhookService.createWebhookRouteMessage(webhookEvent));
            DeliveryAttempt deliveryAttempt = webhookService.createAttempt(webhookRouteMessage);
            Assertions.assertThat(deliveryAttempt.getAttemptNumber()).isEqualTo(attempt);
            Assertions.assertThat(deliveryAttempt.getRetryCount()).isEqualTo(attempt - 1);
            Assertions.assertThat(deliveryAttempt.getDeadLettered()).as("attempt %d", attempt).isEqualTo(attempt == maximumAttempts);

            Optional<RetryPublication> retryPublication = webhookService.planRetry(webhookRouteMessage);
            if (attempt == maximumAttempts) {
                Assertions.assertThat(retryPublication).isEmpty();
            } else {
                Assertions.assertThat(retryPublication).as("after attempt %d", attempt).isPresent();
                RetryPublication nextRetryPublication = retryPublication.orElseThrow();
                Assertions.assertThat(nextRetryPublication.topic()).isEqualTo(retryTopics.get(attempt - 1));
                webhookEvent = nextRetryPublication.webhookEvent();
            }
        }
        Mockito.verify(restComponent, Mockito.times(maximumAttempts)).sendWebhook(Mockito.any());
    }

    private static DeliveryAttemptResult retryableResult() {
        return new DeliveryAttemptResult(
                DeliveryOutcome.RETRYABLE_FAILURE,
                503,
                2_123L,
                Instant.parse("2026-07-10T12:00:00Z"),
                Instant.parse("2026-07-10T12:00:02.123456789Z"),
                new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null)
        );
    }

    @ParameterizedTest
    @CsvSource({"order created, false", "order~created, false", "order\u001Fcreated, true", "order\u007Fcreated, true", "order.é, true", "delivery.🚀, true"})
    void validatesPrintableAsciiEventTypesForDeliveryAndRetry(String eventType, boolean rejected) {
        WebhookService webhookService = service(new ObjectMapper(), WebhookPropertiesFixtures.create(4));
        WebhookEvent webhookEvent = WebhookEvent.newBuilder(webhookEvent(1, 1, 0, Instant.EPOCH)).setEventType(eventType).build();
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(webhookEvent, null);

        Assertions.assertThat(webhookService.hasImpossibleDeliveryState(webhookRouteMessage)).isEqualTo(rejected);
        Assertions.assertThat(webhookService.hasMalformedRetryEnvelope(webhookRouteMessage)).isEqualTo(rejected);
    }

    @ParameterizedTest
    @CsvSource({
            "0, 0, 0, , false",
            "3, 0, 0, , false",
            "4, 0, 0, , true",
            "5, 0, 0, , true",
            "-1, 0, 0, , true",
            "0, -1, 0, , true",
            "0, 0, -1, , true",
            "1, 3, 0, , false",
            "0, 0, 0, 2026-07-10T12:00:00Z, false"
    })
    void detectsOnlyImpossibleDeliveryStates(int attempts, int retries, int replays, Instant nextEligibleAt, boolean impossible) {
        WebhookService webhookService = service(new ObjectMapper(), WebhookPropertiesFixtures.create(4));
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(webhookEvent(attempts, retries, replays, nextEligibleAt), null);

        Assertions.assertThat(webhookService.hasImpossibleDeliveryState(webhookRouteMessage)).isEqualTo(impossible);
    }

    @ParameterizedTest
    @CsvSource({"4, 4, 1, false", "7, 4, 1, false", "8, 4, 1, true", "4, 4, 0, true", "2, -1, 1, true", "2, 3, 1, true", "2147483646, 2147483646, 2, false", "2147483647, 2147483646, 2, true"})
    void appliesTheSameGenerationBudgetToDeliveryAndRetries(int attempts, int generationStart, int generation, boolean exhaustedOrInvalid) {
        WebhookService webhookService = service(new ObjectMapper(), WebhookPropertiesFixtures.create(4));
        WebhookEvent webhookEvent = WebhookEvent.newBuilder(event(attempts, 0, generation)).setGenerationStartAttemptCount(generationStart).build();
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(webhookEvent, retryableResult());

        Assertions.assertThat(webhookService.hasImpossibleDeliveryState(webhookRouteMessage)).isEqualTo(exhaustedOrInvalid);
        Assertions.assertThat(webhookService.planRetry(webhookRouteMessage).isEmpty()).isEqualTo(exhaustedOrInvalid);
    }

    @ParameterizedTest
    @CsvSource({
            "0, 0, 0, , true",
            "4, 0, 0, 2026-07-10T12:00:00Z, true",
            "-1, 0, 0, 2026-07-10T12:00:00Z, true",
            "0, -1, 0, 2026-07-10T12:00:00Z, true",
            "0, 0, -1, 2026-07-10T12:00:00Z, true",
            "0, 0, 0, 2026-07-10T13:10:00.000000001Z, true",
            "0, 0, 0, 2026-07-10T13:10:00Z, false",
            "0, 3, 0, 2026-07-10T12:00:00Z, false"
    })
    void detectsMalformedRetryEnvelopesAtTheMaximumPermittedWaitBoundary(int attempts, int retries, int replays, Instant nextEligibleAt, boolean malformed) {
        Clock clock = Clock.fixed(Instant.parse("2026-07-10T12:00:00Z"), ZoneOffset.UTC);
        WebhookService webhookService = webhookService(new ObjectMapper(), WebhookPropertiesFixtures.create(4), Mockito.mock(ProducerTemplate.class), clock);
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(webhookEvent(attempts, retries, replays, nextEligibleAt), null);

        Assertions.assertThat(webhookService.hasMalformedRetryEnvelope(webhookRouteMessage)).isEqualTo(malformed);
    }

    @ParameterizedTest
    @CsvSource({"2026-07-10T12:00:30Z, 30", "2026-07-10T12:00:00Z, 0", "2026-07-10T11:59:59.999999999Z, 0", ", 0"})
    void calculatesEligibilityWaitBeforeAtAndAfterTheEligibleInstant(Instant nextEligibleAt, long expectedWaitSeconds) {
        Instant now = Instant.parse("2026-07-10T12:00:00Z");
        WebhookService webhookService = webhookService(new ObjectMapper(), WebhookPropertiesFixtures.create(), Mockito.mock(ProducerTemplate.class), Clock.fixed(now, ZoneOffset.UTC));
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(webhookEvent(0, 0, 0, nextEligibleAt), null);

        Assertions.assertThat(webhookService.eligibilityWait(webhookRouteMessage)).isEqualTo(Duration.ofSeconds(expectedWaitSeconds));
    }

    @Test
    void restoresInterruptionAndThrowsWhenEligibilityWaitingIsInterrupted() {
        Instant now = Instant.parse("2026-07-10T12:00:00Z");
        WebhookService webhookService = webhookService(new ObjectMapper(), WebhookPropertiesFixtures.create(), Mockito.mock(ProducerTemplate.class), Clock.fixed(now, ZoneOffset.UTC));
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(webhookEvent(0, 0, 0, now.plusSeconds(30)), null);

        Thread.currentThread().interrupt();
        try {
            EligibilityWaitInterruptedException eligibilityWaitInterruptedException = Assertions.catchThrowableOfType(EligibilityWaitInterruptedException.class, () -> webhookService.awaitEligibility(webhookRouteMessage));

            Assertions.assertThat(eligibilityWaitInterruptedException).hasMessage("Eligibility wait was interrupted").hasCauseInstanceOf(InterruptedException.class);
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void publishesAnEndpointKeyedInitialEventWithTheAcknowledgedIdAndInjectedTime() {
        ProducerTemplate producerTemplate = Mockito.mock(ProducerTemplate.class);
        ObjectMapper objectMapper = new ObjectMapper();
        Instant createdAt = Instant.parse("2026-07-10T12:00:00Z");
        WebhookService webhookService = webhookService(objectMapper, WebhookPropertiesFixtures.create(), producerTemplate, Clock.fixed(createdAt, ZoneOffset.UTC));

        UUID eventId = webhookService.ingestEvent(new EventIngestRequest("order.created", objectMapper.createObjectNode().put("order", 42)));

        ArgumentCaptor<WebhookEvent> webhookEventCaptor = ArgumentCaptor.forClass(WebhookEvent.class);
        Mockito.verify(producerTemplate).sendBodyAndHeader(Mockito.eq("kafka:webhook-events"), webhookEventCaptor.capture(), Mockito.eq(KafkaConstants.KEY), Mockito.eq("00000000-0000-0000-0000-000000000002"));
        WebhookEvent webhookEvent = webhookEventCaptor.getValue();
        Assertions.assertThat(webhookEvent.getEventId()).isEqualTo(eventId.toString());
        Assertions.assertThat(webhookEvent.getEventType()).isEqualTo("order.created");
        Assertions.assertThat(webhookEvent.getTenantId()).isEqualTo("00000000-0000-0000-0000-000000000001");
        Assertions.assertThat(webhookEvent.getEndpointId()).isEqualTo("00000000-0000-0000-0000-000000000002");
        Assertions.assertThat(webhookEvent.getCreatedAt()).isEqualTo(createdAt);
        Assertions.assertThat(webhookEvent.getPayload()).isEqualTo(ByteBuffer.wrap("{\"order\":42}".getBytes(StandardCharsets.UTF_8)));
        Assertions.assertThat(webhookEvent.getDeliveryAttemptCount()).isZero();
        Assertions.assertThat(webhookEvent.getRetryCount()).isZero();
        Assertions.assertThat(webhookEvent.getNextEligibleAt()).isNull();
        Assertions.assertThat(webhookEvent.getReplayCount()).isZero();
        Assertions.assertThat(webhookEvent.getGenerationStartAttemptCount()).isZero();
        Assertions.assertThat(webhookEvent.getReplayCommandId()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void restoresInterruptionAndWrapsInterruptedPublication(boolean kafkaInterrupt) {
        ProducerTemplate producerTemplate = Mockito.mock(ProducerTemplate.class);
        ObjectMapper objectMapper = new ObjectMapper();
        WebhookService webhookService = webhookService(objectMapper, WebhookPropertiesFixtures.create(), producerTemplate, Clock.systemUTC());
        EventIngestRequest eventIngestRequest = new EventIngestRequest("order.created", objectMapper.createObjectNode());
        Throwable interruption = kafkaInterrupt ? new InterruptException("Kafka send interrupted") : new InterruptedException("Kafka send interrupted");
        Thread.interrupted();
        Mockito.doThrow(new RuntimeException(interruption)).when(producerTemplate).sendBodyAndHeader(Mockito.anyString(), Mockito.any(), Mockito.anyString(), Mockito.any());

        try {
            Assertions.assertThatThrownBy(() -> webhookService.ingestEvent(eventIngestRequest)).isInstanceOf(EventPublicationException.class);
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void restoresInterruptionAndDropsSensitiveCausesFromDeadLetterPublicationFailure() {
        ProducerTemplate producerTemplate = Mockito.mock(ProducerTemplate.class);
        WebhookService webhookService = webhookService(new ObjectMapper(), WebhookPropertiesFixtures.create(1), producerTemplate, Clock.systemUTC());
        WebhookEvent completedWebhookEvent = event(1);
        WebhookRouteMessage webhookRouteMessage = new WebhookRouteMessage(completedWebhookEvent, retryableResult());
        RuntimeException rawException = new RuntimeException("payload-marker", new InterruptedException("signing-secret"));
        rawException.addSuppressed(new IllegalStateException("suppressed payload-marker"));
        Mockito.doThrow(rawException).when(producerTemplate).sendBodyAndHeader("kafka:webhook-events-dead-letter", completedWebhookEvent, KafkaConstants.KEY, completedWebhookEvent.getEndpointId());

        try {
            Throwable throwable = Assertions.catchThrowable(() -> webhookService.publishDeadLetter(webhookRouteMessage));
            Assertions.assertThat(throwable).isInstanceOf(IllegalStateException.class).hasMessage("Dead-letter publication failed [topic=webhook-events-dead-letter]").hasNoCause();
            Assertions.assertThat(throwable.getSuppressed()).isEmpty();
            Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private static WebhookService service(ObjectMapper objectMapper) {
        return service(objectMapper, WebhookPropertiesFixtures.create());
    }

    private static WebhookService service(ObjectMapper objectMapper, WebhookProperties webhookProperties) {
        return webhookService(objectMapper, webhookProperties, Mockito.mock(ProducerTemplate.class), Clock.systemUTC());
    }

    private static WebhookService webhookService(ObjectMapper objectMapper, WebhookProperties webhookProperties, ProducerTemplate producerTemplate, Clock clock) {
        return new WebhookService(Mockito.mock(RestComponent.class), objectMapper, webhookProperties, KAFKA_CONSUMER_PROPERTIES, new WebhookEventPublisher(producerTemplate), clock);
    }

    private static WebhookEvent event() {
        return webhookEvent(0, 0, 0, null);
    }

    private static WebhookEvent event(int deliveryAttemptCount) {
        return webhookEvent(deliveryAttemptCount, 0, 0, null);
    }

    private static WebhookEvent event(int deliveryAttemptCount, int retryCount, int replayCount) {
        return webhookEvent(deliveryAttemptCount, retryCount, replayCount, null);
    }

    private static WebhookEvent webhookEvent(int deliveryAttemptCount, int retryCount, int replayCount, Instant nextEligibleAt) {
        return new WebhookEvent(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                "order.created",
                "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
                "cccccccc-cccc-cccc-cccc-cccccccccccc",
                Instant.EPOCH,
                ByteBuffer.wrap("{\"secret\":\"payload-marker\",\"key\":\"signing-secret\"}".getBytes(StandardCharsets.UTF_8)),
                retryCount,
                nextEligibleAt,
                deliveryAttemptCount,
                replayCount,
                0,
                null
        );
    }
}
