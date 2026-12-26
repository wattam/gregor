package gregor.config;

import gregor.config.properties.AutomaticDisablementProperties;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;

import java.time.Duration;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class AutomaticDisablementPropertiesFixtures {

    public static AutomaticDisablementProperties enabled() {
        return new AutomaticDisablementProperties(true, 20, Duration.ofHours(24));
    }

    public static AutomaticDisablementProperties disabled() {
        return new AutomaticDisablementProperties(false, 20, Duration.ofHours(24));
    }
}
