package gregor.component;

import org.apache.kafka.common.errors.InterruptException;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class InterruptsTests {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void restoresDirectAndNestedInterruptions(boolean kafkaInterrupt) {
        try {
            Throwable interruption = kafkaInterrupt ? new InterruptException("Kafka") : new InterruptedException("Java");
            Thread.interrupted();
            Interrupts.restoreIfNeeded(interruption);
            Assertions.assertThat(Thread.interrupted()).isTrue();
            Interrupts.restoreIfNeeded(new IllegalStateException(new RuntimeException(interruption)));
            Assertions.assertThat(Thread.interrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void unrelatedFailuresLeaveTheFlagUnchanged() {
        try {
            IllegalStateException illegalStateException = new IllegalStateException("interrupted");
            Interrupts.restoreIfNeeded(illegalStateException);
            Assertions.assertThat(Thread.interrupted()).isFalse();
            Thread.currentThread().interrupt();
            Interrupts.restoreIfNeeded(illegalStateException);
            Assertions.assertThat(Thread.interrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }
}
