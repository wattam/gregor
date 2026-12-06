package gregor.component;

import lombok.NoArgsConstructor;
import org.apache.commons.lang3.StringUtils;

import java.util.Objects;
import java.util.UUID;

@NoArgsConstructor
public final class UuidParser {

    public static UUID parse(String value, String errorMessage) {
        if (Objects.nonNull(value)) {
            UUID uuid;
            try {
                uuid = UUID.fromString(value);
            } catch (IllegalArgumentException exception) {
                throw new IllegalArgumentException(errorMessage);
            }
            if (Objects.equals(uuid.toString(), StringUtils.toRootLowerCase(value))) {
                return uuid;
            }
        }
        throw new IllegalArgumentException(errorMessage);
    }
}
