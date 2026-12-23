package gregor.component;

import gregor.dto.EndpointHealthCursor;
import gregor.entity.EndpointHealthKey;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.UUID;

class EndpointHealthCursorCodecTests {

    // Bytes: fffffffffffffffe f0000000000000008000000000000001 00112233445566778899aabbccddeeff.
    private static final String ENCODED_CURSOR = "__________7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u_w";
    private static final EndpointHealthCursor ENDPOINT_HEALTH_CURSOR = new EndpointHealthCursor(
            -2L,
            new EndpointHealthKey(UUID.fromString("f0000000-0000-0000-8000-000000000001"), UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"))
    );

    @Test
    void encodesTheFixedBinaryForm() {
        Assertions.assertThat(EndpointHealthCursorCodec.encode(ENDPOINT_HEALTH_CURSOR)).isEqualTo(ENCODED_CURSOR);
    }

    @Test
    void decodesTheFixedBinaryForm() {
        Assertions.assertThat(EndpointHealthCursorCodec.decode(ENCODED_CURSOR)).isEqualTo(ENDPOINT_HEALTH_CURSOR);
    }

    // Cases: empty, 39 bytes, 41 bytes, padding, noncanonical trailing bits, the standard Base64 alphabet, whitespace, and another invalid character.
    @ParameterizedTest
    @ValueSource(strings = {
            "",
            "__________7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u",
            "__________7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u_wA",
            "__________7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u_w==",
            "__________7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u_x",
            "//////////7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u/w",
            " __________7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u_w",
            "!_________7wAAAAAAAAAIAAAAAAAAABABEiM0RVZneImaq7zN3u_w"
    })
    void rejectsEveryOtherForm(String cursor) {
        Assertions.assertThatIllegalArgumentException().isThrownBy(() -> EndpointHealthCursorCodec.decode(cursor)).withMessage("Endpoint health cursor is invalid");
    }
}
