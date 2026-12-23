package gregor.entity;

// Only CLOSED and OPEN are stored. HALF_OPEN is derived.
public enum CircuitBreakerState {
    CLOSED, OPEN, HALF_OPEN
}
