package gregor.service;

import gregor.component.EndpointHealthCursorCodec;
import gregor.dto.EndpointHealthCursor;
import gregor.dto.EndpointHealthItemResponse;
import gregor.dto.EndpointHealthPageResponse;
import gregor.dto.EndpointHealthQuery;
import gregor.dto.EndpointHealthResponse;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthKey;
import gregor.entity.StoredEndpointHealth;
import gregor.exception.EndpointHealthQueryException;
import gregor.exception.EndpointHealthQueryException.Reason;
import gregor.repository.EndpointHealthRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

@Service
@RequiredArgsConstructor
public class EndpointHealthQueryService {

    private final EndpointHealthRepository endpointHealthRepository;

    public EndpointHealthResponse find(EndpointHealthKey endpointHealthKey) {
        StoredEndpointHealth storedEndpointHealth = read(() -> this.endpointHealthRepository.findStoredByKey(endpointHealthKey)).orElseThrow(() -> new EndpointHealthQueryException(Reason.NOT_FOUND));
        return validHealth(storedEndpointHealth).map(EndpointHealthResponse::from).orElseThrow(() -> new EndpointHealthQueryException(Reason.UNAVAILABLE));
    }

    public EndpointHealthPageResponse list(EndpointHealthQuery endpointHealthQuery) {
        int limit = endpointHealthQuery.limit();
        // The extra record shows whether another page exists.
        List<StoredEndpointHealth> storedEndpointHealths = read(() -> this.endpointHealthRepository.findStored(endpointHealthQuery, limit + 1));
        List<EndpointHealthItemResponse> endpointHealthItemResponses = storedEndpointHealths.stream().limit(limit).map(EndpointHealthQueryService::toItem).toList();
        String nextCursor = storedEndpointHealths.size() > limit ? encodeCursor(storedEndpointHealths.get(limit - 1)) : null;
        return new EndpointHealthPageResponse(endpointHealthItemResponses, nextCursor);
    }

    private static EndpointHealthItemResponse toItem(StoredEndpointHealth storedEndpointHealth) {
        return validHealth(storedEndpointHealth).map(EndpointHealthItemResponse::fromValid).orElseGet(() -> EndpointHealthItemResponse.fromInvalid(storedEndpointHealth.endpointHealthKey()));
    }

    private static Optional<EndpointHealth> validHealth(StoredEndpointHealth storedEndpointHealth) {
        EndpointHealth endpointHealth = storedEndpointHealth.endpointHealth();
        return Objects.nonNull(endpointHealth) && EndpointHealthPolicy.isConsistent(endpointHealth) ? Optional.of(endpointHealth) : Optional.empty();
    }

    private static String encodeCursor(StoredEndpointHealth storedEndpointHealth) {
        return EndpointHealthCursorCodec.encode(new EndpointHealthCursor(storedEndpointHealth.token(), storedEndpointHealth.endpointHealthKey()));
    }

    private static <T> T read(Supplier<T> storageRead) {
        try {
            return storageRead.get();
        } catch (RuntimeException exception) {
            throw new EndpointHealthQueryException(Reason.UNAVAILABLE);
        }
    }
}
