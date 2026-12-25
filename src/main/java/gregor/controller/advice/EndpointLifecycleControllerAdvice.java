package gregor.controller.advice;

import gregor.controller.EndpointLifecycleController;
import gregor.exception.EndpointLifecycleException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = EndpointLifecycleController.class)
public class EndpointLifecycleControllerAdvice {

    @ExceptionHandler(EndpointLifecycleException.class)
    public ProblemDetail handleLifecycleFailure(EndpointLifecycleException endpointLifecycleException) {
        return switch (endpointLifecycleException.getReason()) {
            case INVALID_REQUEST -> ProblemDetails.create(HttpStatus.BAD_REQUEST, "Invalid request", "The path or request body is invalid.");
            case WRITES_DISABLED -> ProblemDetails.create(HttpStatus.FORBIDDEN, "Lifecycle writes disabled", "Endpoint lifecycle writes are disabled.");
            case REVISION_CONFLICT -> ProblemDetails.create(HttpStatus.CONFLICT, "Revision conflict", "The expected revision is not the current revision.");
            case UNSUPPORTED_MEDIA_TYPE -> ProblemDetails.create(HttpStatus.UNSUPPORTED_MEDIA_TYPE, "Unsupported media type", "The request body must be application/json.");
            case UNAVAILABLE -> ProblemDetails.create(HttpStatus.SERVICE_UNAVAILABLE, "Endpoint lifecycle unavailable", "Endpoint lifecycle state could not be read or confirmed.");
        };
    }
}
