package gregor.exception;

public class CircuitBreakerReadInterruptedException extends RuntimeException {

    public CircuitBreakerReadInterruptedException() {
        super("Circuit breaker read was interrupted");
    }
}
