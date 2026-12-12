package gregor.dto;

import java.time.Duration;
import java.util.List;

public record RetryTier(String topic, Duration retryDelay) {

    public static final List<RetryTier> ORDERED = List.of(
            new RetryTier("webhook-events-retry-1m", Duration.ofMinutes(1)),
            new RetryTier("webhook-events-retry-10m", Duration.ofMinutes(10)),
            new RetryTier("webhook-events-retry-1h", Duration.ofHours(1))
    );
}
