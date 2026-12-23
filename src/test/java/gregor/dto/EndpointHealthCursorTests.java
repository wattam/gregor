package gregor.dto;

import gregor.entity.EndpointHealthKey;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.UUID;

class EndpointHealthCursorTests {

    private static final EndpointHealthCursor ENDPOINT_HEALTH_CURSOR = new EndpointHealthCursor(
            7L,
            new EndpointHealthKey(UUID.fromString("80000000-0000-0000-0000-000000000000"), UUID.fromString("80000000-0000-0000-0000-000000000000"))
    );

    // Keys are ordered by unsigned bytes. A signed comparison would reverse the high-bit cases.
    @ParameterizedTest
    @CsvSource({
            "7, 80000000-0000-0000-0000-000000000000, 80000000-0000-0000-0000-000000000000, true",
            "7, 80000000-0000-0000-0000-000000000000, 7fffffff-ffff-ffff-ffff-ffffffffffff, true",
            "7, 80000000-0000-0000-0000-000000000000, 80000000-0000-0000-0000-000000000001, false",
            "7, 80000000-0000-0000-0000-000000000000, 80000000-0000-0000-8000-000000000000, false",
            "7, 7fffffff-ffff-ffff-ffff-ffffffffffff, ffffffff-ffff-ffff-ffff-ffffffffffff, true",
            "7, ffffffff-ffff-ffff-ffff-ffffffffffff, 00000000-0000-0000-0000-000000000000, false",
            "6, 80000000-0000-0000-0000-000000000000, 80000000-0000-0000-0000-000000000000, false",
            "8, 00000000-0000-0000-0000-000000000000, 00000000-0000-0000-0000-000000000000, false"
    })
    void coversOnlyKeysAtOrBeforeTheCursorKeyWithTheSameToken(long token, UUID tenantId, UUID endpointId, boolean covered) {
        Assertions.assertThat(ENDPOINT_HEALTH_CURSOR.covers(token, new EndpointHealthKey(tenantId, endpointId))).isEqualTo(covered);
    }
}
