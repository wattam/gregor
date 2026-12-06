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
            case INVALID_REQUEST -> problem(HttpStatus.BAD_REQUEST, "Invalid request", "An occurrence UUID and an empty request body are required.");
            case NOT_FOUND -> problem(HttpStatus.NOT_FOUND, "Occurrence not found", "The dead-letter occurrence is unknown or expired.");
            case CONFLICT -> problem(HttpStatus.CONFLICT, "Replay already accepted", "A replay was already accepted for this occurrence.");
            case UNAVAILABLE -> problem(HttpStatus.SERVICE_UNAVAILABLE, "Replay admission unavailable", "Replay admission could not be confirmed.");
        };
    }

    private static ProblemDetail problem(HttpStatus httpStatus, String title, String detail) {
        ProblemDetail problemDetail = ProblemDetail.forStatusAndDetail(httpStatus, detail);
        problemDetail.setTitle(title);
        return problemDetail;
    }
}
