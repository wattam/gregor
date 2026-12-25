package gregor.config;

import gregor.config.properties.CircuitBreakerProperties;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Duration;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class CircuitBreakerPropertiesFixtures {

    public static CircuitBreakerProperties create() {
        return new CircuitBreakerProperties(5, Duration.ofHours(24), Duration.ofMinutes(1), 1, 1);
    }

    public static CircuitBreakerProperties withFailureRule(int failureThreshold, Duration failureWindow) {
        return new CircuitBreakerProperties(failureThreshold, failureWindow, Duration.ofMinutes(1), 1, 1);
    }

    public static CircuitBreakerProperties withCooldown(Duration cooldown) {
        return new CircuitBreakerProperties(5, Duration.ofHours(24), cooldown, 1, 1);
    }

    public static CircuitBreakerProperties withSuccessThreshold(int halfOpenSuccessThreshold) {
        return new CircuitBreakerProperties(5, Duration.ofHours(24), Duration.ofMinutes(1), halfOpenSuccessThreshold, halfOpenSuccessThreshold);
    }

    public static CircuitBreakerProperties withMaximumProbes(int halfOpenMaximumProbes) {
        return new CircuitBreakerProperties(5, Duration.ofHours(24), Duration.ofMinutes(1), 1, halfOpenMaximumProbes);
    }
}
