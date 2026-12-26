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

@Validated
@ConfigurationProperties("gregor.webhook.automatic-disablement")
public record AutomaticDisablementProperties(boolean enabled, @Min(1) @Max(100) int failureThreshold, @NotNull @DurationMin(millis = 1) @DurationMax(days = 30) Duration failurePeriod) {

    @AssertTrue(message = "failure-period must be a whole number of milliseconds")
    public boolean isFailurePeriodInWholeMilliseconds() {
        return WholeMilliseconds.matches(this.failurePeriod);
    }
}
