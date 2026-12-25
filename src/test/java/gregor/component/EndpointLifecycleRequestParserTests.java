package gregor.component;

import gregor.dto.EndpointLifecycleCommandRequest;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

class EndpointLifecycleRequestParserTests {

    private static final String VALID_BODY = body("0", "\"alice\"", "\"Receiver maintenance\"");

    private final EndpointLifecycleRequestParser endpointLifecycleRequestParser = new EndpointLifecycleRequestParser(new JsonMapper());

    @ParameterizedTest
    @ValueSource(longs = {0L, 1L, Long.MAX_VALUE})
    void acceptsRevisionsAtTheirBounds(long expectedRevision) {
        Assertions.assertThat(this.parse(body(Long.toString(expectedRevision), "\"alice\"", "\"Receiver maintenance\""))).isEqualTo(new EndpointLifecycleCommandRequest(expectedRevision, "alice", "Receiver maintenance"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "-1", "1.0", "1.5", "1e2", "\"1\"", "true", "[1]", "9223372036854775808"})
    void rejectsInvalidRevisions(String expectedRevision) {
        this.assertInvalid(body(expectedRevision, "\"alice\"", "\"Receiver maintenance\""));
    }

    @ParameterizedTest
    @MethodSource("validActors")
    void returnsValidActorsUnchanged(String actor) {
        Assertions.assertThat(this.parse(body("0", quoted(actor), "\"Receiver maintenance\"")).actor()).isEqualTo(actor);
    }

    private static Stream<String> validActors() {
        return Stream.of("a", "a".repeat(128), " alice ", "alice~!");
    }

    @ParameterizedTest
    @MethodSource("invalidActors")
    void rejectsInvalidActors(String actor) {
        this.assertInvalid(body("0", actor, "\"Receiver maintenance\""));
    }

    private static Stream<String> invalidActors() {
        return Stream.of("null", "1", "true", "[\"alice\"]", quoted(""), quoted("   "), quoted("a".repeat(129)), quoted("al\\tice"), quoted("al\\u007Fice"), quoted("é"), quoted("🚀"));
    }

    @ParameterizedTest
    @MethodSource("validReasons")
    void returnsValidReasonsUnchanged(String reason) {
        Assertions.assertThat(this.parse(body("0", "\"alice\"", quoted(reason))).reason()).isEqualTo(reason);
    }

    private static Stream<String> validReasons() {
        return Stream.of("r", "r".repeat(512), "🚀".repeat(512), "  Wartung für 🚀  ");
    }

    @ParameterizedTest
    @MethodSource("invalidReasons")
    void rejectsInvalidReasons(String reason) {
        this.assertInvalid(body("0", "\"alice\"", reason));
    }

    private static Stream<String> invalidReasons() {
        return Stream.of("null", "1", "{}", quoted(""), quoted("   "), quoted("r".repeat(513)), quoted("🚀".repeat(513)), quoted("a\\u0000b"), quoted("a\\nb"), quoted("a\\u007Fb"), quoted("a\\u0085b"), quoted("a\\uD83Db"), quoted("a\\uDE80b"));
    }

    @Test
    void acceptsAnEscapedSurrogatePair() {
        Assertions.assertThat(this.parse(body("0", "\"alice\"", quoted("\\uD83D\\uDE80"))).reason()).isEqualTo("🚀");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "{", "null", "[]", "\"text\"", "1", "{}", "{\"expectedRevision\":0,\"actor\":\"alice\"}", "{\"expectedRevision\":0,\"reason\":\"maintenance\"}", "{\"actor\":\"alice\",\"reason\":\"maintenance\"}", "{\"expectedRevision\":0,\"actor\":\"alice\",\"comment\":\"maintenance\"}", "{\"expectedRevision\":0,\"actor\":\"alice\",\"reason\":\"maintenance\",\"actorType\":\"SYSTEM\"}", "{\"expectedRevision\":0,\"actor\":\"alice\",\"actor\":\"alice\",\"reason\":\"maintenance\"}"})
    void rejectsMalformedBodiesAndWrongFieldSets(String body) {
        this.assertInvalid(body);
    }

    @ParameterizedTest
    @ValueSource(strings = {" {}", " true", " x", "}"})
    void rejectsTrailingContent(String trailingContent) {
        this.assertInvalid(VALID_BODY + trailingContent);
    }

    @Test
    void rejectsBytesThatAreNotUtf8() {
        // ISO-8859-1 writes one byte for each character, so these bodies hold raw invalid UTF-8 sequences.
        this.assertInvalid(body("0", "\"alice\"", quoted("\u00C3(")).getBytes(StandardCharsets.ISO_8859_1));
        this.assertInvalid(body("0", "\"alice\"", quoted("\u00ED\u00A0\u0080")).getBytes(StandardCharsets.ISO_8859_1));
        this.assertInvalid(VALID_BODY.getBytes(StandardCharsets.UTF_16));
        this.assertInvalid(VALID_BODY.getBytes(StandardCharsets.UTF_16LE));
    }

    private EndpointLifecycleCommandRequest parse(String body) {
        return this.endpointLifecycleRequestParser.parse(body.getBytes(StandardCharsets.UTF_8));
    }

    private void assertInvalid(String body) {
        this.assertInvalid(body.getBytes(StandardCharsets.UTF_8));
    }

    private void assertInvalid(byte[] bodyBytes) {
        Assertions.assertThatThrownBy(() -> this.endpointLifecycleRequestParser.parse(bodyBytes)).isExactlyInstanceOf(IllegalArgumentException.class).hasMessage("Lifecycle command body is invalid").hasNoCause();
    }

    private static String body(String expectedRevision, String actor, String reason) {
        return "{\"expectedRevision\":%s,\"actor\":%s,\"reason\":%s}".formatted(expectedRevision, actor, reason);
    }

    private static String quoted(String text) {
        return "\"" + text + "\"";
    }
}
