package gregor.repository;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import gregor.dto.EndpointHealthQuery;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

record EndpointHealthStatements(
        PreparedStatement select,
        PreparedStatement insert,
        PreparedStatement replace,
        PreparedStatement selectStored,
        Map<ListFilter, PreparedStatement> selectList
) {

    private static final String HEALTH_COLUMNS = "revision, state, transitioned_at, newest_attempted_at, consecutive_failures, consecutive_successes, signals";

    static EndpointHealthStatements prepare(CqlSession cqlSession, String endpointHealthTable) {
        return new EndpointHealthStatements(
                cqlSession.prepare(
                        """
                        SELECT %s
                        FROM %s WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id
                        """.formatted(HEALTH_COLUMNS, endpointHealthTable)
                ),
                cqlSession.prepare(
                        """
                        INSERT INTO %s (
                            tenant_id, endpoint_id, revision, state, transitioned_at, newest_attempted_at, consecutive_failures, consecutive_successes, signals
                        ) VALUES (
                            :tenant_id, :endpoint_id, :revision, :state, :transitioned_at, :newest_attempted_at, :consecutive_failures, :consecutive_successes, :signals
                        ) IF NOT EXISTS
                        """.formatted(endpointHealthTable)
                ),
                cqlSession.prepare(
                        """
                        UPDATE %s SET revision = :revision, state = :state, transitioned_at = :transitioned_at, newest_attempted_at = :newest_attempted_at,
                            consecutive_failures = :consecutive_failures, consecutive_successes = :consecutive_successes, signals = :signals
                        WHERE tenant_id = :tenant_id AND endpoint_id = :endpoint_id
                        IF revision = :expected_revision
                        """.formatted(endpointHealthTable)
                ),
                cqlSession.prepare(selectStoredCql(endpointHealthTable, List.of("tenant_id = :tenant_id", "endpoint_id = :endpoint_id"))),
                ListFilter.all().collect(Collectors.toUnmodifiableMap(Function.identity(), listFilter -> cqlSession.prepare(selectStoredCql(endpointHealthTable, listFilter.conditions()))))
        );
    }

    private static String selectStoredCql(String endpointHealthTable, List<String> conditions) {
        String selection = "SELECT tenant_id, endpoint_id, token(tenant_id, endpoint_id) AS partition_token, %s FROM %s".formatted(HEALTH_COLUMNS, endpointHealthTable);
        return conditions.isEmpty() ? selection : selection + " WHERE " + String.join(" AND ", conditions);
    }

    record ListFilter(boolean tenantId, boolean state, boolean cursor) {

        static ListFilter of(EndpointHealthQuery endpointHealthQuery) {
            return new ListFilter(Objects.nonNull(endpointHealthQuery.tenantId()), Objects.nonNull(endpointHealthQuery.state()), Objects.nonNull(endpointHealthQuery.endpointHealthCursor()));
        }

        private static Stream<ListFilter> all() {
            List<Boolean> flags = List.of(false, true);
            return flags.stream().flatMap(tenantId -> flags.stream().flatMap(state -> flags.stream().map(cursor -> new ListFilter(tenantId, state, cursor))));
        }

        private List<String> conditions() {
            List<String> conditions = new ArrayList<>();
            if (this.tenantId) {
                conditions.add("tenant_id = :tenant_id");
            }
            if (this.state) {
                conditions.add("state = :state");
            }
            if (this.cursor) {
                // The bound is inclusive because several keys can share the cursor token.
                conditions.add("token(tenant_id, endpoint_id) >= :partition_token");
            }
            return conditions;
        }
    }
}
