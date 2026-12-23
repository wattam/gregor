package gregor.dto;

import gregor.entity.EndpointHealthKey;

import java.util.Comparator;

public record EndpointHealthCursor(long token, EndpointHealthKey endpointHealthKey) {

    // Cassandra orders keys that share a token by unsigned bytes. UUID text has the same order, but UUID.compareTo is signed.
    private static final Comparator<EndpointHealthKey> KEY_ORDER = Comparator
            .comparing((EndpointHealthKey endpointHealthKey) -> endpointHealthKey.tenantId().toString())
            .thenComparing(endpointHealthKey -> endpointHealthKey.endpointId().toString());

    // Returns true for a row that an earlier page already passed.
    public boolean covers(long rowToken, EndpointHealthKey rowEndpointHealthKey) {
        return this.token == rowToken && KEY_ORDER.compare(rowEndpointHealthKey, this.endpointHealthKey) <= 0;
    }
}
