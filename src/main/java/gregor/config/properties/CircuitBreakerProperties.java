package gregor.config.properties;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.hibernate.validator.constraints.time.DurationMax;
import org.hibernate.validator.constraints.time.DurationMin;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.Objects;

@Validated
@ConfigurationProperties("gregor.webhook.circuit-breaker")
public record CircuitBreakerProperties(
        @Min(1) @Max(100) int failureThreshold,
        @NotNull @DurationMin(millis = 1) @DurationMax(hours = 24) Duration failureWindow,
        @NotNull @DurationMin(millis = 1) @DurationMax(hours = 24) Duration cooldown,
        @Min(1) @Max(100) int halfOpenSuccessThreshold,
        @Min(1) @Max(100) int halfOpenMaximumProbes
) {

    private static final int NANOS_PER_MILLISECOND = 1_000_000;

    @AssertTrue(message = "failure-window must be a whole number of milliseconds")
    public boolean isFailureWindowInWholeMilliseconds() {
        return hasWholeMilliseconds(this.failureWindow);
    }

    @AssertTrue(message = "cooldown must be a whole number of milliseconds")
    public boolean isCooldownInWholeMilliseconds() {
        return hasWholeMilliseconds(this.cooldown);
    }

    @AssertTrue(message = "half-open-maximum-probes must be at least half-open-success-threshold")
    public boolean isMaximumProbesSufficient() {
        return this.halfOpenMaximumProbes >= this.halfOpenSuccessThreshold;
    }

    private static boolean hasWholeMilliseconds(Duration duration) {
        return Objects.isNull(duration) || duration.toNanosPart() % NANOS_PER_MILLISECOND == 0;
    }
}
