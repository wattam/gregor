package gregor.controller.advice;

import gregor.controller.ReplayController;
import gregor.exception.ReplayAdmissionException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice(assignableTypes = ReplayController.class)
public class ReplayControllerAdvice {

    @ExceptionHandler(ReplayAdmissionException.class)
    public ProblemDetail handleReplayFailure(ReplayAdmissionException replayAdmissionException) {
        return switch (replayAdmissionException.getReason()) {
            case INVALID_REQUEST -> ProblemDetails.create(HttpStatus.BAD_REQUEST, "Invalid request", "An occurrence UUID and an empty request body are required.");
            case NOT_FOUND -> ProblemDetails.create(HttpStatus.NOT_FOUND, "Occurrence not found", "The dead-letter occurrence is unknown or expired.");
            case CONFLICT -> ProblemDetails.create(HttpStatus.CONFLICT, "Replay already accepted", "A replay was already accepted for this occurrence.");
            case UNAVAILABLE -> ProblemDetails.create(HttpStatus.SERVICE_UNAVAILABLE, "Replay admission unavailable", "Replay admission could not be confirmed.");
        };
    }
}
