package gregor.controller;

import gregor.component.SignatureComponent;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RequiredArgsConstructor
@RestController
@RequestMapping("/api/mocked-webhook-receiver")
public class MockReceiveController {

    private final SignatureComponent signatureComponent;

    @PostMapping
    public ResponseEntity<Void> receive(
            @RequestBody byte[] bodyBytes,
            @RequestHeader(name = "webhook-id", required = false) String webhookId,
            @RequestHeader(name = "webhook-timestamp", required = false) String timestampHeader,
            @RequestHeader(name = "webhook-signature", required = false) String signatureHeader
    ) {
        if (this.signatureComponent.verify(webhookId, timestampHeader, signatureHeader, bodyBytes)) {
            return ResponseEntity.noContent().build();
        }
        return ResponseEntity.status(401).build();
    }
}
