package gregor.exception;

import lombok.Getter;

@Getter
public final class ReplayAdmissionException extends RuntimeException {

    public enum Reason {INVALID_REQUEST, NOT_FOUND, CONFLICT, UNAVAILABLE}

    private final Reason reason;

    public ReplayAdmissionException(Reason reason) {
        super(reason.name());
        this.reason = reason;
    }
}
