package gregor.controller;

import gregor.component.EndpointHealthCursorCodec;
import gregor.component.UuidParser;
import gregor.dto.EndpointHealthCursor;
import gregor.dto.EndpointHealthPageResponse;
import gregor.dto.EndpointHealthQuery;
import gregor.dto.EndpointHealthResponse;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import gregor.exception.EndpointHealthQueryException;
import gregor.exception.EndpointHealthQueryException.Reason;
import gregor.service.EndpointHealthQueryService;
import lombok.RequiredArgsConstructor;
import org.apache.commons.lang3.StringUtils;
import org.jspecify.annotations.Nullable;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/endpoint-health")
public class EndpointHealthController {

    private static final int DEFAULT_LIMIT = 50;
    private static final Pattern LIMIT_PATTERN = Pattern.compile("[1-9][0-9]?|100");

    private final EndpointHealthQueryService endpointHealthQueryService;

    @GetMapping("/{tenantId}/{endpointId}")
    public EndpointHealthResponse find(@PathVariable("tenantId") String tenantId, @PathVariable("endpointId") String endpointId) {
        EndpointHealthKey endpointHealthKey;
        try {
            endpointHealthKey = new EndpointHealthKey(parseTenantId(tenantId), UuidParser.parse(endpointId, "Endpoint ID must be a UUID"));
        } catch (IllegalArgumentException exception) {
            throw new EndpointHealthQueryException(Reason.INVALID_REQUEST);
        }
        return this.endpointHealthQueryService.find(endpointHealthKey);
    }

    @GetMapping
    public EndpointHealthPageResponse list(@RequestParam MultiValueMap<String, String> requestParameters) {
        EndpointHealthQuery endpointHealthQuery;
        try {
            UUID tenantId = parseParameter(requestParameters, "tenantId", EndpointHealthController::parseTenantId);
            EndpointHealthState endpointHealthState = parseParameter(requestParameters, "state", EndpointHealthState::valueOf);
            Integer limit = parseParameter(requestParameters, "limit", EndpointHealthController::parseLimit);
            EndpointHealthCursor endpointHealthCursor = parseParameter(requestParameters, "cursor", EndpointHealthCursorCodec::decode);
            endpointHealthQuery = new EndpointHealthQuery(tenantId, endpointHealthState, Objects.requireNonNullElse(limit, DEFAULT_LIMIT), endpointHealthCursor);
        } catch (IllegalArgumentException exception) {
            throw new EndpointHealthQueryException(Reason.INVALID_REQUEST);
        }
        return this.endpointHealthQueryService.list(endpointHealthQuery);
    }

    private static <T> @Nullable T parseParameter(MultiValueMap<String, String> requestParameters, String parameterName, Function<String, T> parser) {
        List<String> parameterValues = requestParameters.get(parameterName);
        if (Objects.isNull(parameterValues)) {
            return null;
        }
        if (parameterValues.size() != 1 || StringUtils.isEmpty(parameterValues.getFirst())) {
            throw new IllegalArgumentException("Query parameter must have exactly one nonempty value");
        }
        return parser.apply(parameterValues.getFirst());
    }

    private static UUID parseTenantId(String tenantId) {
        return UuidParser.parse(tenantId, "Tenant ID must be a UUID");
    }

    private static int parseLimit(String limit) {
        if (!LIMIT_PATTERN.matcher(limit).matches()) {
            throw new IllegalArgumentException("Limit must be an integer from 1 through 100");
        }
        return Integer.parseInt(limit);
    }
}
