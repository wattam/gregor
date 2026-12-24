package gregor.component;

import io.micrometer.core.instrument.MeterRegistry;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.mockito.Mockito;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class MeterRegistryFixtures {

    public static MeterRegistry failing() {
        return Mockito.mock(
                MeterRegistry.class,
                _ -> {
                    throw new IllegalStateException("private metric detail");
                }
        );
    }
}
