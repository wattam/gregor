package gregor.config.properties;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Objects;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class WholeMilliseconds {

    private static final int NANOS_PER_MILLISECOND = 1_000_000;

    // A null duration is reported by its own constraint.
    static boolean matches(@Nullable Duration duration) {
        return Objects.isNull(duration) || duration.toNanosPart() % NANOS_PER_MILLISECOND == 0;
    }
}
