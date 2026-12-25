package gregor.controller.advice;

import gregor.controller.EndpointHealthController;
import gregor.exception.EndpointHealthQueryException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = EndpointHealthController.class)
public class EndpointHealthControllerAdvice {

    @ExceptionHandler(EndpointHealthQueryException.class)
    public ProblemDetail handleQueryFailure(EndpointHealthQueryException endpointHealthQueryException) {
        return switch (endpointHealthQueryException.getReason()) {
            case INVALID_REQUEST -> ProblemDetails.create(HttpStatus.BAD_REQUEST, "Invalid request", "A path or query parameter is invalid.");
            case NOT_FOUND -> ProblemDetails.create(HttpStatus.NOT_FOUND, "Endpoint health not found", "The endpoint has no health record.");
            case UNAVAILABLE -> ProblemDetails.create(HttpStatus.SERVICE_UNAVAILABLE, "Endpoint health unavailable", "Endpoint health could not be read.");
        };
    }
}
