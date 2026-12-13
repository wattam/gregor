package gregor.dto;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.apache.commons.lang3.StringUtils;
import tools.jackson.databind.JsonNode;

import java.util.Objects;

public record EventIngestRequest(@NotBlank String eventType, @NotNull JsonNode payload) {

    @AssertTrue(message = "eventType must be safe for an HTTP header")
    public boolean isEventTypeHttpHeaderSafe() {
        return Objects.isNull(this.eventType) || StringUtils.isAsciiPrintable(this.eventType);
    }

    @AssertTrue(message = "payload must not be JSON null")
    public boolean isPayloadNotJsonNull() {
        return Objects.isNull(this.payload) || !this.payload.isNull();
    }
}
