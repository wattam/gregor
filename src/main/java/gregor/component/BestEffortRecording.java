package gregor.component;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class BestEffortRecording {

    static void record(Runnable transitionLog, Runnable transitionMetric, Runnable metricFailureLog) {
        writeLog(transitionLog);
        try {
            transitionMetric.run();
        } catch (RuntimeException exception) {
            writeLog(metricFailureLog);
        }
    }

    private static void writeLog(Runnable logCall) {
        try {
            logCall.run();
        } catch (RuntimeException exception) {
            // A log failure has no other output.
        }
    }
}
