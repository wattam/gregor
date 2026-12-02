package gregor.config.properties;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("gregor.kafka")
public record KafkaConcurrencyProperties(
        @NotNull @Positive Integer listenerConcurrency,
        @NotNull @Positive Integer sourceConcurrency,
        @NotNull @Positive Integer retryConcurrency,
        @NotNull @Positive Integer deliveryAttemptConcurrency,
        @NotNull @Positive Integer deadLetterConcurrency
) {

    // Bind as text so Spring cannot truncate numeric YAML values before validation.
    @ConstructorBinding
    private KafkaConcurrencyProperties(String listenerConcurrency, String sourceConcurrency, String retryConcurrency, String deliveryAttemptConcurrency, String deadLetterConcurrency) {
        this(
                parseCount("listener-concurrency", listenerConcurrency),
                parseCount("source-concurrency", sourceConcurrency),
                parseCount("retry-concurrency", retryConcurrency),
                parseCount("delivery-attempt-concurrency", deliveryAttemptConcurrency),
                parseCount("dead-letter-concurrency", deadLetterConcurrency)
        );
    }

    private static Integer parseCount(String propertyName, String count) {
        if (StringUtils.isBlank(count)) {
            return null;
        }
        try {
            return Integer.valueOf(count.strip());
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("gregor.kafka." + propertyName + " must be a positive 32-bit integer", exception);
        }
    }
}
