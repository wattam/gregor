package gregor.dto;

import gregor.avro.DeliveryFailureDetails;
import org.jspecify.annotations.Nullable;

import java.time.Instant;

public record DeliveryAttemptResult(DeliveryOutcome outcome, Integer httpStatus, long latencyMs, Instant attemptedAt, Instant completedAt, @Nullable DeliveryFailureDetails details) {}
