package gregor.exception;

import lombok.Getter;

@Getter
public final class EndpointHealthQueryException extends RuntimeException {

    public enum Reason {INVALID_REQUEST, NOT_FOUND, UNAVAILABLE}

    private final Reason reason;

    public EndpointHealthQueryException(Reason reason) {
        super(reason.name());
        this.reason = reason;
    }
}
