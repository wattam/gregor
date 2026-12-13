package gregor.component;

import gregor.avro.DeliveryAttemptRecord;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.avro.WebhookEvent;
import gregor.config.properties.WebhookProperties;
import gregor.dto.DeliveryAttemptResult;
import gregor.dto.DeliveryOutcome;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.io.IOException;
import java.net.ProtocolException;
import java.net.URI;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

@Component
public class RestComponent {

    private static final int MAXIMUM_RESPONSE_READ_BYTES = 4_096;

    private final RestClient restClient;
    private final SignatureComponent signatureComponent;
    private final Clock clock;
    private final URI receiverUri;

    public RestComponent(RestClient restClient, SignatureComponent signatureComponent, Clock clock, WebhookProperties webhookProperties) {
        this.restClient = restClient;
        this.signatureComponent = signatureComponent;
        this.clock = clock;
        this.receiverUri = webhookProperties.receiverUrl();
    }

    public DeliveryAttemptResult sendWebhook(WebhookEvent webhookEvent) {
        byte[] requestBodyBytes = ByteBuffers.copyRemaining(webhookEvent.getPayload());
        Instant attemptedAt = Instant.now(this.clock);
        long webhookTimestamp = attemptedAt.getEpochSecond();
        String signature = this.signatureComponent.sign(webhookEvent.getEventId(), webhookTimestamp, requestBodyBytes);
        long startNanos = System.nanoTime();
        try {
            int httpStatus = this.restClient
                    .post()
                    .uri(this.receiverUri)
                    .contentType(new MediaType(MediaType.APPLICATION_JSON, StandardCharsets.UTF_8))
                    .header("webhook-event-type", webhookEvent.getEventType())
                    .header("webhook-id", webhookEvent.getEventId())
                    .header("webhook-timestamp", Long.toString(webhookTimestamp))
                    .header("webhook-signature", signature)
                    .body(requestBodyBytes)
                    .exchange((_, convertibleClientHttpResponse) -> {
                        int responseStatus = convertibleClientHttpResponse.getStatusCode().value();
                        // Keep bounded read failures in the transport failure boundary. Discard receiver content.
                        convertibleClientHttpResponse.getBody().readNBytes(MAXIMUM_RESPONSE_READ_BYTES);
                        return responseStatus;
                    });
            Instant completedAt = Instant.now(this.clock);
            DeliveryOutcome deliveryOutcome = classifyStatus(httpStatus);
            DeliveryFailureDetails deliveryFailureDetails = Objects.equals(deliveryOutcome, DeliveryOutcome.SUCCEEDED) ? null : new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null);

            return new DeliveryAttemptResult(deliveryOutcome, httpStatus, elapsedMilliseconds(startNanos), attemptedAt, completedAt, deliveryFailureDetails);
        } catch (RestClientException restClientException) {
            Instant completedAt = Instant.now(this.clock);
            return new DeliveryAttemptResult(DeliveryOutcome.RETRYABLE_FAILURE, null, elapsedMilliseconds(startNanos), attemptedAt, completedAt, classifyTransportFailure(restClientException));
        }
    }

    private static DeliveryOutcome classifyStatus(int httpStatus) {
        if (httpStatus >= 200 && httpStatus < 300) {
            return DeliveryOutcome.SUCCEEDED;
        }
        if (httpStatus == 408 || httpStatus == 429 || httpStatus >= 500) {
            return DeliveryOutcome.RETRYABLE_FAILURE;
        }
        if (httpStatus >= 300) {
            return DeliveryOutcome.PERMANENT_FAILURE;
        }
        return DeliveryOutcome.RETRYABLE_FAILURE;
    }

    private static DeliveryFailureDetails classifyTransportFailure(RestClientException restClientException) {
        IOException transportIOException = null;
        for (Throwable throwable = restClientException; Objects.nonNull(throwable); throwable = throwable.getCause()) {
            switch (throwable) {
                case HttpTimeoutException httpTimeoutException -> {
                    return transportFailureDetails(DeliveryFailureType.TIMEOUT, httpTimeoutException);
                }
                case ProtocolException protocolException -> {
                    return transportFailureDetails(DeliveryFailureType.INVALID_RESPONSE, protocolException);
                }
                case IOException ioException -> transportIOException = ioException;
                default -> {
                }
            }
        }
        if (Objects.nonNull(transportIOException)) {
            return transportFailureDetails(DeliveryFailureType.CONNECTION_FAILURE, transportIOException);
        }
        return transportFailureDetails(DeliveryFailureType.INVALID_RESPONSE, Objects.requireNonNull(restClientException));
    }

    private static DeliveryFailureDetails transportFailureDetails(DeliveryFailureType deliveryFailureType, Throwable throwable) {
        String exceptionClass = throwable.getClass().getSimpleName();
        return new DeliveryFailureDetails(deliveryFailureType, exceptionClass.length() > DeliveryAttemptRecord.MAXIMUM_EXCEPTION_CLASS_LENGTH ? null : exceptionClass);
    }

    private static long elapsedMilliseconds(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }
}
