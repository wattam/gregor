package gregor.component;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class BestEffortRecording {

    static void record(Runnable eventLog, Runnable eventMetric, Runnable metricFailureLog) {
        writeLog(eventLog);
        try {
            eventMetric.run();
        } catch (RuntimeException exception) {
            writeLog(metricFailureLog);
        }
    }

    static void writeLog(Runnable logCall) {
        try {
            logCall.run();
        } catch (RuntimeException exception) {
            // A log failure has no other output.
        }
    }
}
