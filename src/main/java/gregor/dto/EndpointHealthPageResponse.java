package gregor.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import org.jspecify.annotations.Nullable;

import java.util.List;

public record EndpointHealthPageResponse(@JsonInclude(JsonInclude.Include.ALWAYS) List<EndpointHealthItemResponse> items, @Nullable String nextCursor) {}
