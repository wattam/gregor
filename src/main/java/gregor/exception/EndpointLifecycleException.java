package gregor.exception;

import lombok.Getter;

@Getter
public final class EndpointLifecycleException extends RuntimeException {

    public enum Reason {
        INVALID_REQUEST,
        WRITES_DISABLED,
        REVISION_CONFLICT,
        UNSUPPORTED_MEDIA_TYPE,
        UNAVAILABLE
    }

    private final Reason reason;

    public EndpointLifecycleException(Reason reason) {
        super(reason.name());
        this.reason = reason;
    }
}
