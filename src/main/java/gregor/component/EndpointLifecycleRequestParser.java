package gregor.component;

import gregor.dto.EndpointLifecycleCommandRequest;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

@Component
@RequiredArgsConstructor
public class EndpointLifecycleRequestParser {

    private static final int FIELD_COUNT = 3;
    private static final int MAXIMUM_ACTOR_LENGTH = 128;
    private static final int MAXIMUM_REASON_CODE_POINTS = 512;

    private final ObjectMapper objectMapper;

    public EndpointLifecycleCommandRequest parse(byte[] bodyBytes) {
        JsonNode bodyJsonNode = this.readBody(bodyBytes);
        JsonNode expectedRevisionJsonNode = bodyJsonNode.path("expectedRevision");
        JsonNode actorJsonNode = bodyJsonNode.path("actor");
        JsonNode reasonJsonNode = bodyJsonNode.path("reason");
        if (!bodyJsonNode.isObject() || bodyJsonNode.size() != FIELD_COUNT || !isValidRevision(expectedRevisionJsonNode) || !isValidActor(actorJsonNode) || !isValidReason(reasonJsonNode)) {
            throw invalidBody();
        }
        return new EndpointLifecycleCommandRequest(expectedRevisionJsonNode.longValue(), actorJsonNode.stringValue(), reasonJsonNode.stringValue());
    }

    private JsonNode readBody(byte[] bodyBytes) {
        try {
            String body = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bodyBytes)).toString();
            return this.objectMapper.reader().with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body);
        } catch (CharacterCodingException | JacksonException exception) {
            throw invalidBody();
        }
    }

    private static boolean isValidRevision(JsonNode jsonNode) {
        return jsonNode.isIntegralNumber() && jsonNode.canConvertToLong() && jsonNode.longValue() >= 0L;
    }

    private static boolean isValidActor(JsonNode jsonNode) {
        if (!jsonNode.isString()) {
            return false;
        }
        String actor = jsonNode.stringValue();
        return !StringUtils.isBlank(actor) && StringUtils.isAsciiPrintable(actor) && actor.length() <= MAXIMUM_ACTOR_LENGTH;
    }

    private static boolean isValidReason(JsonNode jsonNode) {
        if (!jsonNode.isString()) {
            return false;
        }
        String reason = jsonNode.stringValue();
        return !StringUtils.isBlank(reason) && reason.codePointCount(0, reason.length()) <= MAXIMUM_REASON_CODE_POINTS && reason.codePoints().noneMatch(EndpointLifecycleRequestParser::isControlOrSurrogate);
    }

    // A surrogate code point is unpaired. A pair is one supplementary code point.
    private static boolean isControlOrSurrogate(int codePoint) {
        return Character.isISOControl(codePoint) || Character.getType(codePoint) == Character.SURROGATE;
    }

    private static IllegalArgumentException invalidBody() {
        return new IllegalArgumentException("Lifecycle command body is invalid");
    }
}
