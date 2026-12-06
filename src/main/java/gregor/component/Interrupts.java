package gregor.component;

import lombok.NoArgsConstructor;
import org.apache.kafka.common.errors.InterruptException;

import java.util.Objects;

@NoArgsConstructor
public final class Interrupts {

    public static void restoreIfNeeded(Throwable throwable) {
        for (Throwable cause = throwable; Objects.nonNull(cause); cause = cause.getCause()) {
            if (cause instanceof InterruptedException || cause instanceof InterruptException) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
