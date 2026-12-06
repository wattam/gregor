package gregor.controller;

import gregor.component.UuidParser;
import gregor.dto.ReplayAcceptedResponse;
import gregor.exception.ReplayAdmissionException;
import gregor.exception.ReplayAdmissionException.Reason;
import gregor.service.ReplayAdmissionService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.io.InputStream;
import java.util.UUID;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/dead-letter-occurrences")
public class ReplayController {

    private final ReplayAdmissionService replayAdmissionService;

    @PostMapping("/{occurrenceId}/replay")
    public ResponseEntity<ReplayAcceptedResponse> replay(@PathVariable("occurrenceId") String occurrenceId, InputStream requestBody) {
        UUID parsedOccurrenceId;
        boolean empty;
        try {
            parsedOccurrenceId = UuidParser.parse(occurrenceId, "Occurrence ID must be a UUID");
            empty = requestBody.read() == -1;
        } catch (IOException | RuntimeException exception) {
            throw new ReplayAdmissionException(Reason.INVALID_REQUEST);
        }
        if (!empty) {
            throw new ReplayAdmissionException(Reason.INVALID_REQUEST);
        }
        return ResponseEntity.accepted().body(this.replayAdmissionService.admit(parsedOccurrenceId));
    }
}
