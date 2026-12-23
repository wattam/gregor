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
            case INVALID_REQUEST -> problem(HttpStatus.BAD_REQUEST, "Invalid request", "A path or query parameter is invalid.");
            case NOT_FOUND -> problem(HttpStatus.NOT_FOUND, "Endpoint health not found", "The endpoint has no health record.");
            case UNAVAILABLE -> problem(HttpStatus.SERVICE_UNAVAILABLE, "Endpoint health unavailable", "Endpoint health could not be read.");
        };
    }

    private static ProblemDetail problem(HttpStatus httpStatus, String title, String detail) {
        ProblemDetail problemDetail = ProblemDetail.forStatusAndDetail(httpStatus, detail);
        problemDetail.setTitle(title);
        return problemDetail;
    }
}
