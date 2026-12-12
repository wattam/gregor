package gregor.service;

import gregor.component.SignatureComponent;
import gregor.config.WebhookPropertiesFixtures;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;

class SignatureComponentTests {

    @Test
    void matchesAStandardWebhooksHmacTestVector() {
        byte[] secretBytes = "01234567890123456789012345678901".getBytes(StandardCharsets.UTF_8);
        String configuredSecret = "whsec_" + Base64.getEncoder().encodeToString(secretBytes);
        SignatureComponent signatureComponent = signer(configuredSecret);
        byte[] bodyBytes = "{\"x\":\"é\"}".getBytes(StandardCharsets.UTF_8);

        String signature = signatureComponent.sign("event-123", 1_700_000_000L, bodyBytes);

        Assertions.assertThat(signature).isEqualTo("v1,mhwyQeB5kaTceeNCFewr2qPTce8jPJfx5RT7Hd6SRQQ=");
    }

    @ParameterizedTest
    @CsvSource({"24, KHmzmRMH162TeZmLEjFJhk/PHDxmEcfS7zCKzoJaNpA=", "64, pkoRity3HOVaw34LGchYO1rQuDHHorY7CVUKYvfwCqU="})
    void verifiesAtBothSecretLengthLimitsWithZeroTolerance(int length, String digest) {
        byte[] secretBytes = new byte[length];
        for (int index = 0; index < length; index++) {
            secretBytes[index] = (byte) index;
        }
        String secret = "whsec_" + Base64.getEncoder().encodeToString(secretBytes);
        SignatureComponent signatureComponent = signer(secret);
        byte[] bodyBytes = "{}".getBytes(StandardCharsets.UTF_8);
        Assertions.assertThat(signatureComponent.sign("event-123", 1000, bodyBytes)).isEqualTo("v1," + digest);
        Assertions.assertThat(signatureComponent.verify("event-123", "1000", "v1," + digest, bodyBytes)).isTrue();
        SignatureComponent laterSignatureComponent = new SignatureComponent(WebhookPropertiesFixtures.create(secret, Duration.ZERO), Clock.fixed(Instant.ofEpochSecond(1001), ZoneOffset.UTC));
        Assertions.assertThat(laterSignatureComponent.verify("event-123", "1000", "v1," + digest, bodyBytes)).isFalse();
        Assertions.assertThat(signatureComponent.verify("event-123", "1000", "v2," + digest, bodyBytes)).isFalse();
        Assertions.assertThat(signatureComponent.verify("event-123", "1000", "v1," + digest, null)).isFalse();
    }

    @Test
    void rejectsSecretsWithoutThePrefixValidBase64OrRequiredDecodedLength() {
        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> signer("secret")).withMessage("Webhook signing secret must use the whsec_ prefix");
        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> signer("whsec_!")).withMessage("Webhook signing secret must contain valid Base64");
        for (int length : new int[]{23, 65}) {
            String secret = "whsec_" + Base64.getEncoder().encodeToString(new byte[length]);
            Assertions.assertThatIllegalArgumentException().isThrownBy(() -> signer(secret)).withMessage("Webhook signing secret must decode to between 24 and 64 bytes");
        }
    }

    private static SignatureComponent signer(String secret) {
        return new SignatureComponent(WebhookPropertiesFixtures.create(secret, Duration.ZERO), Clock.fixed(Instant.ofEpochSecond(1000, 999_999_999), ZoneOffset.UTC));
    }
}
