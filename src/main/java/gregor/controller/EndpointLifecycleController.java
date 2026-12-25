package gregor.controller;

import gregor.component.EndpointLifecycleRequestParser;
import gregor.component.UuidParser;
import gregor.dto.EndpointLifecycleAction;
import gregor.dto.EndpointLifecycleCommandRequest;
import gregor.dto.EndpointLifecycleInspectionResponse;
import gregor.dto.EndpointLifecycleResponse;
import gregor.entity.EndpointHealthKey;
import gregor.exception.EndpointLifecycleException;
import gregor.exception.EndpointLifecycleException.Reason;
import gregor.service.EndpointLifecycleService;
import lombok.RequiredArgsConstructor;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpHeaders;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/endpoint-lifecycle")
public class EndpointLifecycleController {

    private final EndpointLifecycleService endpointLifecycleService;
    private final EndpointLifecycleRequestParser endpointLifecycleRequestParser;

    @GetMapping("/{tenantId}/{endpointId}")
    public EndpointLifecycleInspectionResponse inspect(@PathVariable("tenantId") String tenantId, @PathVariable("endpointId") String endpointId) {
        return this.endpointLifecycleService.inspect(parseKey(tenantId, endpointId));
    }

    @PostMapping(path = "/{tenantId}/{endpointId}/disable", produces = MediaType.APPLICATION_JSON_VALUE)
    public EndpointLifecycleResponse disable(@PathVariable("tenantId") String tenantId, @PathVariable("endpointId") String endpointId, @RequestHeader(name = HttpHeaders.CONTENT_TYPE, required = false) @Nullable String contentType, InputStream requestBody) {
        return this.apply(EndpointLifecycleAction.DISABLE, tenantId, endpointId, contentType, requestBody);
    }

    @PostMapping(path = "/{tenantId}/{endpointId}/re-enable", produces = MediaType.APPLICATION_JSON_VALUE)
    public EndpointLifecycleResponse reEnable(@PathVariable("tenantId") String tenantId, @PathVariable("endpointId") String endpointId, @RequestHeader(name = HttpHeaders.CONTENT_TYPE, required = false) @Nullable String contentType, InputStream requestBody) {
        return this.apply(EndpointLifecycleAction.RE_ENABLE, tenantId, endpointId, contentType, requestBody);
    }

    private EndpointLifecycleResponse apply(EndpointLifecycleAction endpointLifecycleAction, String tenantId, String endpointId, @Nullable String contentType, InputStream requestBody) {
        EndpointHealthKey endpointHealthKey = parseKey(tenantId, endpointId);
        byte[] bodyBytes = readBody(requestBody);
        requireJson(contentType);
        return this.endpointLifecycleService.apply(endpointHealthKey, endpointLifecycleAction, this.parseCommand(bodyBytes));
    }

    private EndpointLifecycleCommandRequest parseCommand(byte[] bodyBytes) {
        try {
            return this.endpointLifecycleRequestParser.parse(bodyBytes);
        } catch (IllegalArgumentException exception) {
            throw new EndpointLifecycleException(Reason.INVALID_REQUEST);
        }
    }

    private static EndpointHealthKey parseKey(String tenantId, String endpointId) {
        try {
            return new EndpointHealthKey(UuidParser.parse(tenantId, "Tenant ID must be a UUID"), UuidParser.parse(endpointId, "Endpoint ID must be a UUID"));
        } catch (IllegalArgumentException exception) {
            throw new EndpointLifecycleException(Reason.INVALID_REQUEST);
        }
    }

    private static byte[] readBody(InputStream requestBody) {
        byte[] bodyBytes;
        try {
            bodyBytes = requestBody.readAllBytes();
        } catch (IOException exception) {
            throw new EndpointLifecycleException(Reason.INVALID_REQUEST);
        }
        if (bodyBytes.length == 0) {
            throw new EndpointLifecycleException(Reason.INVALID_REQUEST);
        }
        return bodyBytes;
    }

    // Parameters are ignored because the body is always read as UTF-8.
    private static void requireJson(@Nullable String contentType) {
        if (Objects.isNull(contentType) || !MediaType.APPLICATION_JSON.equalsTypeAndSubtype(parseMediaType(contentType))) {
            throw new EndpointLifecycleException(Reason.UNSUPPORTED_MEDIA_TYPE);
        }
    }

    private static MediaType parseMediaType(String contentType) {
        try {
            return MediaType.parseMediaType(contentType);
        } catch (InvalidMediaTypeException exception) {
            throw new EndpointLifecycleException(Reason.UNSUPPORTED_MEDIA_TYPE);
        }
    }
}
