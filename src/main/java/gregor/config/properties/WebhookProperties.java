package gregor.config.properties;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.hibernate.validator.constraints.time.DurationMin;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.net.URI;
import java.time.Duration;

@Validated
@ConfigurationProperties("gregor.webhook")
public record WebhookProperties(
        String tenantId,
        String endpointId,
        @NotNull URI receiverUrl,
        @NotBlank String signingSecret,
        @NotNull @DurationMin(inclusive = false) Duration connectionTimeout,
        @NotNull Duration responseTimeout,
        @NotNull @DurationMin Duration receiverTimestampTolerance,
        @Min(1) @Max(WebhookProperties.MAXIMUM_ATTEMPTS) int maximumAttempts
) {

    public static final int MAXIMUM_ATTEMPTS = 4;
}
