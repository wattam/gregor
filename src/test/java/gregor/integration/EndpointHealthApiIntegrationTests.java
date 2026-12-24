package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.Statement;
import gregor.entity.EndpointHealthKey;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.commons.lang3.Strings;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.UnaryOperator;

class EndpointHealthApiIntegrationTests {

    private static final Instant FIRST_ATTEMPTED_AT = LiveEndpointHealthApplication.FIRST_ATTEMPTED_AT;

    @Test
    void returnsTheProjectedRecordAndCountsOnlyItsTransitions() throws Exception {
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(UnaryOperator.identity(), replayTestStore.option())) {
            EndpointHealthKey endpointHealthKey = newKey(UUID.randomUUID());
            UUID newestEventId = UUID.randomUUID();
            Assertions.assertThat(application.getRecord(endpointHealthKey).getStatus()).isEqualTo(404);
            application.project(endpointHealthKey, "SFFFFF", FIRST_ATTEMPTED_AT);
            application.project(endpointHealthKey, newestEventId, false, FIRST_ATTEMPTED_AT.plusSeconds(6));
            application.project(endpointHealthKey, newestEventId, false, FIRST_ATTEMPTED_AT.plusSeconds(6));
            Map<String, Object> storedRow = application.rows().healthRow(endpointHealthKey);

            MockHttpServletResponse response = application.getRecord(endpointHealthKey);

            Assertions.assertThat(response.getStatus()).isEqualTo(200);
            JsonNode recordJsonNode = application.read(response);
            Assertions.assertThat(recordJsonNode.propertyNames()).containsExactlyInAnyOrder("tenantId", "endpointId", "state", "transitionedAt", "newestAttemptedAt", "consecutiveFailures", "consecutiveSuccesses", "recentFailures");
            assertUnhealthyFields(recordJsonNode, endpointHealthKey);
            JsonNode failuresJsonNode = recordJsonNode.get("recentFailures");
            Assertions.assertThat(failuresJsonNode.valueStream().map(failureJsonNode -> Instant.parse(failureJsonNode.get("attemptedAt").asString()))).containsExactly(
                    FIRST_ATTEMPTED_AT.plusSeconds(6),
                    FIRST_ATTEMPTED_AT.plusSeconds(5),
                    FIRST_ATTEMPTED_AT.plusSeconds(4),
                    FIRST_ATTEMPTED_AT.plusSeconds(3),
                    FIRST_ATTEMPTED_AT.plusSeconds(2),
                    FIRST_ATTEMPTED_AT.plusSeconds(1)
            );
            JsonNode newestFailureJsonNode = failuresJsonNode.get(0);
            Assertions.assertThat(newestFailureJsonNode.propertyNames()).containsExactlyInAnyOrder("eventId", "replayCount", "attemptNumber", "attemptedAt", "outcome", "httpStatus", "failureType");
            Assertions.assertThat(newestFailureJsonNode.get("eventId").asString()).isEqualTo(newestEventId.toString());
            Assertions.assertThat(newestFailureJsonNode.get("replayCount").asInt()).isZero();
            Assertions.assertThat(newestFailureJsonNode.get("attemptNumber").asInt()).isEqualTo(1);
            Assertions.assertThat(newestFailureJsonNode.get("outcome").asString()).isEqualTo("RETRYABLE_FAILURE");
            Assertions.assertThat(newestFailureJsonNode.get("httpStatus").asInt()).isEqualTo(503);
            Assertions.assertThat(newestFailureJsonNode.get("failureType").asString()).isEqualTo("HTTP_FAILURE");

            JsonNode pageJsonNode = application.list("tenantId=" + endpointHealthKey.tenantId());
            Assertions.assertThat(pageJsonNode.propertyNames()).containsExactly("items");
            Assertions.assertThat(pageJsonNode.get("items").values()).singleElement().satisfies(itemJsonNode -> {
                Assertions.assertThat(itemJsonNode.propertyNames()).containsExactlyInAnyOrder("tenantId", "endpointId", "state", "transitionedAt", "newestAttemptedAt", "consecutiveFailures", "consecutiveSuccesses");
                assertUnhealthyFields(itemJsonNode, endpointHealthKey);
            });
            Assertions.assertThat(application.rows().healthRow(endpointHealthKey)).isEqualTo(storedRow);
            Assertions.assertThat(transitionCounts(application)).isEqualTo(Map.of("NONE to HEALTHY", 1.0D, "HEALTHY to DEGRADED", 1.0D, "DEGRADED to UNHEALTHY", 1.0D));
        }
    }

    @Test
    void filtersAndTraversesValidAndInvalidRecordsWithoutChangingThem() throws Exception {
        try (
                ReplayTestStore replayTestStore = new ReplayTestStore();
                LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean, replayTestStore.option())
        ) {
            UUID firstTenantId = UUID.randomUUID();
            UUID secondTenantId = UUID.randomUUID();
            Set<UUID> healthyEndpointIds = projectAll(application, firstTenantId, "S", 2);
            Set<UUID> degradedEndpointIds = projectAll(application, firstTenantId, "F", 1);
            Set<UUID> unhealthyEndpointIds = projectAll(application, firstTenantId, "FFFFF", 1);
            Set<UUID> secondHealthyEndpointIds = projectAll(application, secondTenantId, "S", 1);
            Set<UUID> secondDegradedEndpointIds = projectAll(application, secondTenantId, "F", 1);
            EndpointHealthKey unreadableEndpointHealthKey = projectInvalid(application, firstTenantId, "signals = null");
            EndpointHealthKey missingStateEndpointHealthKey = projectInvalid(application, firstTenantId, "state = null");
            EndpointHealthKey unknownStateEndpointHealthKey = projectInvalid(application, firstTenantId, "state = 'UNKNOWN'");
            EndpointHealthKey inconsistentEndpointHealthKey = projectInvalid(application, secondTenantId, "state = 'UNHEALTHY'");
            List<EndpointHealthKey> invalidEndpointHealthKeys = List.of(unreadableEndpointHealthKey, missingStateEndpointHealthKey, unknownStateEndpointHealthKey, inconsistentEndpointHealthKey);
            List<Map<String, Object>> invalidRows = invalidEndpointHealthKeys.stream().map(application.rows()::healthRow).toList();
            Set<UUID> invalidEndpointIds = endpointIds(invalidEndpointHealthKeys);
            Set<UUID> firstTenantEndpointIds = union(healthyEndpointIds, degradedEndpointIds, unhealthyEndpointIds, endpointIds(invalidEndpointHealthKeys.subList(0, 3)));
            Set<UUID> firstTenantHealthyEndpointIds = union(healthyEndpointIds, Set.of(unreadableEndpointHealthKey.endpointId()));
            Map<String, Set<UUID>> expectedEndpointIds = new LinkedHashMap<>();
            expectedEndpointIds.put("limit=2", union(firstTenantEndpointIds, secondHealthyEndpointIds, secondDegradedEndpointIds, Set.of(inconsistentEndpointHealthKey.endpointId())));
            expectedEndpointIds.put("limit=2&tenantId=" + firstTenantId, firstTenantEndpointIds);
            expectedEndpointIds.put("limit=2&state=HEALTHY", union(firstTenantHealthyEndpointIds, secondHealthyEndpointIds));
            expectedEndpointIds.put("limit=1&state=UNHEALTHY", union(unhealthyEndpointIds, Set.of(inconsistentEndpointHealthKey.endpointId())));
            expectedEndpointIds.put("limit=2&state=HEALTHY&tenantId=" + firstTenantId, firstTenantHealthyEndpointIds);

            for (Map.Entry<String, Set<UUID>> entry : expectedEndpointIds.entrySet()) {
                List<JsonNode> itemJsonNodes = traverse(application, entry.getKey());

                Assertions.assertThat(itemJsonNodes).as(entry.getKey()).extracting(EndpointHealthApiIntegrationTests::endpointId).containsExactlyInAnyOrderElementsOf(entry.getValue());
                Assertions.assertThat(itemJsonNodes).allSatisfy(itemJsonNode -> assertItemShape(itemJsonNode, invalidEndpointIds.contains(endpointId(itemJsonNode))));
                Assertions.assertThat(traverse(application, entry.getKey())).as("repeated " + entry.getKey()).isEqualTo(itemJsonNodes);
            }

            JsonNode fullPageJsonNode = application.list("limit=3&state=HEALTHY&tenantId=" + firstTenantId);
            Assertions.assertThat(fullPageJsonNode.get("items").size()).isEqualTo(3);
            Assertions.assertThat(fullPageJsonNode.has("nextCursor")).as("the remaining records fill the page").isFalse();
            assertEmptyPage(application.list("tenantId=" + UUID.randomUUID()));
            assertEmptyPage(application.list("state=UNHEALTHY&tenantId=" + UUID.randomUUID()));

            for (EndpointHealthKey endpointHealthKey : invalidEndpointHealthKeys) {
                MockHttpServletResponse response = application.getRecord(endpointHealthKey);
                Assertions.assertThat(response.getStatus()).isEqualTo(503);
                Assertions.assertThat(application.read(response).get("title").asString()).isEqualTo("Endpoint health unavailable");
            }
            Assertions.assertThat(invalidEndpointHealthKeys.stream().map(application.rows()::healthRow).toList()).isEqualTo(invalidRows);

            // Only the API statements select the partition token.
            List<Statement<?>> apiStatements = CassandraTestRows
                    .observedStatements(application.get(CqlSession.class))
                    .stream()
                    .filter(statement -> CassandraTestRows.isHealthSelect(statement) && Strings.CS.contains(CassandraTestRows.cql(statement), "partition_token"))
                    .toList();
            Assertions.assertThat(apiStatements).hasSizeGreaterThan(invalidEndpointHealthKeys.size()).allSatisfy(statement -> {
                Assertions.assertThat(statement.getConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_QUORUM);
                Assertions.assertThat(statement.isIdempotent()).isFalse();
                Assertions.assertThat(statement.isTracing()).isFalse();
                Assertions.assertThat(CassandraTestRows.cql(statement)).doesNotContainIgnoringCase("ALLOW FILTERING");
            });
        }
    }

    @Test
    void returnsEveryUnchangedRecordOnceWhileOthersAreAddedAndChanged() throws Exception {
        try (ReplayTestStore replayTestStore = new ReplayTestStore(); LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(UnaryOperator.identity(), replayTestStore.option())) {
            UUID tenantId = UUID.randomUUID();
            Set<UUID> initialEndpointIds = projectAll(application, tenantId, "F", 8);
            for (String filter : List.of("", "&state=DEGRADED&tenantId=" + tenantId)) {
                String query = "limit=2" + filter;
                List<UUID> initialOrder = endpointIdsOf(traverse(application, query));
                JsonNode firstPageJsonNode = application.list(query);
                List<UUID> returnedEndpointIds = new ArrayList<>(endpointIdsOf(firstPageJsonNode.get("items").valueStream().toList()));
                // Change the record that the cursor names and one record that is not yet returned.
                Set<UUID> changedEndpointIds = Set.of(returnedEndpointIds.getLast(), initialOrder.getLast());
                changedEndpointIds.forEach(endpointId -> application.project(new EndpointHealthKey(tenantId, endpointId), "SSS", FIRST_ATTEMPTED_AT.plusSeconds(60)));
                Set<UUID> addedEndpointIds = projectAll(application, tenantId, "F", 4);

                returnedEndpointIds.addAll(endpointIdsOf(traverse(application, query, firstPageJsonNode.get("nextCursor").asString())));

                Set<UUID> unchangedEndpointIds = new HashSet<>(initialOrder);
                unchangedEndpointIds.removeAll(changedEndpointIds);
                Assertions.assertThat(returnedEndpointIds).as(query).doesNotHaveDuplicates().containsAll(unchangedEndpointIds).isSubsetOf(union(new HashSet<>(initialOrder), addedEndpointIds));
            }
            Assertions.assertThat(endpointIdsOf(traverse(application, "limit=3"))).containsAll(initialEndpointIds);
        }
    }

    @Test
    void acceptsACursorAfterARestartAndWithDifferentFilters() throws Exception {
        try (ReplayTestStore replayTestStore = new ReplayTestStore()) {
            UUID firstTenantId = UUID.randomUUID();
            UUID secondTenantId = UUID.randomUUID();
            Map<UUID, Set<UUID>> healthyEndpointIds = new HashMap<>();
            Map<UUID, Set<UUID>> degradedEndpointIds = new HashMap<>();
            List<UUID> expectedOrder;
            List<UUID> returnedEndpointIds;
            String cursor;
            try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(UnaryOperator.identity(), replayTestStore.option())) {
                for (UUID tenantId : List.of(firstTenantId, secondTenantId)) {
                    healthyEndpointIds.put(tenantId, projectAll(application, tenantId, "S", 2));
                    degradedEndpointIds.put(tenantId, projectAll(application, tenantId, "F", 2));
                }
                expectedOrder = endpointIdsOf(traverse(application, "limit=3"));
                JsonNode firstPageJsonNode = application.list("limit=3");
                returnedEndpointIds = new ArrayList<>(endpointIdsOf(firstPageJsonNode.get("items").valueStream().toList()));
                cursor = firstPageJsonNode.get("nextCursor").asString();
            }

            try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(UnaryOperator.identity(), replayTestStore.option())) {
                returnedEndpointIds.addAll(endpointIdsOf(traverse(application, "limit=3", cursor)));
                Assertions.assertThat(returnedEndpointIds).hasSize(8).containsExactlyElementsOf(expectedOrder);

                List<UUID> remainingEndpointIds = expectedOrder.subList(3, 8);
                assertRemaining(application, "tenantId=" + firstTenantId, cursor, remainingEndpointIds, union(healthyEndpointIds.get(firstTenantId), degradedEndpointIds.get(firstTenantId)));
                assertRemaining(application, "tenantId=" + secondTenantId, cursor, remainingEndpointIds, union(healthyEndpointIds.get(secondTenantId), degradedEndpointIds.get(secondTenantId)));
                assertRemaining(application, "state=DEGRADED", cursor, remainingEndpointIds, union(degradedEndpointIds.get(firstTenantId), degradedEndpointIds.get(secondTenantId)));
                assertRemaining(application, "state=HEALTHY&tenantId=" + firstTenantId, cursor, remainingEndpointIds, healthyEndpointIds.get(firstTenantId));
                assertEmptyPage(application.list("state=UNHEALTHY&cursor=" + cursor));
            }
        }
    }

    private static void assertRemaining(LiveEndpointHealthApplication application, String filter, String cursor, List<UUID> remainingEndpointIds, Set<UUID> matchingEndpointIds) throws Exception {
        List<UUID> expectedEndpointIds = remainingEndpointIds.stream().filter(matchingEndpointIds::contains).toList();
        Assertions.assertThat(endpointIdsOf(traverse(application, "limit=1&" + filter, cursor))).as(filter).containsExactlyElementsOf(expectedEndpointIds);
    }

    private static Set<UUID> projectAll(LiveEndpointHealthApplication application, UUID tenantId, String outcomes, int endpointCount) {
        Set<UUID> endpointIds = new HashSet<>();
        for (int index = 0; index < endpointCount; index++) {
            EndpointHealthKey endpointHealthKey = newKey(tenantId);
            application.project(endpointHealthKey, outcomes, FIRST_ATTEMPTED_AT);
            endpointIds.add(endpointHealthKey.endpointId());
        }
        return endpointIds;
    }

    private static EndpointHealthKey projectInvalid(LiveEndpointHealthApplication application, UUID tenantId, String mutation) {
        EndpointHealthKey endpointHealthKey = newKey(tenantId);
        application.project(endpointHealthKey, "S", FIRST_ATTEMPTED_AT);
        application.rows().mutateHealth(endpointHealthKey, mutation);
        return endpointHealthKey;
    }

    private static List<JsonNode> traverse(LiveEndpointHealthApplication application, String query) throws Exception {
        return traverse(application, query, null);
    }

    private static List<JsonNode> traverse(LiveEndpointHealthApplication application, String query, String firstCursor) throws Exception {
        List<JsonNode> itemJsonNodes = new ArrayList<>();
        String cursor = firstCursor;
        for (int page = 0; page < 50; page++) {
            JsonNode pageJsonNode = application.list(Objects.isNull(cursor) ? query : query + "&cursor=" + cursor);
            Assertions.assertThat(pageJsonNode.propertyNames()).isSubsetOf("items", "nextCursor");
            itemJsonNodes.addAll(pageJsonNode.get("items").values());
            if (!pageJsonNode.has("nextCursor")) {
                return itemJsonNodes;
            }
            cursor = pageJsonNode.get("nextCursor").asString();
        }
        throw new AssertionError("Traversal did not end for " + query);
    }

    private static Map<String, Double> transitionCounts(LiveEndpointHealthApplication application) {
        Map<String, Double> transitionCounts = new LinkedHashMap<>();
        application.get(MeterRegistry.class).find("gregor.endpoint.health.transitions").counters().forEach(counter -> {
            Meter.Id id = counter.getId();
            transitionCounts.put(id.getTag("from") + " to " + id.getTag("to"), counter.count());
        });
        return transitionCounts;
    }

    private static void assertUnhealthyFields(JsonNode jsonNode, EndpointHealthKey endpointHealthKey) {
        Assertions.assertThat(jsonNode.get("tenantId").asString()).isEqualTo(endpointHealthKey.tenantId().toString());
        Assertions.assertThat(jsonNode.get("endpointId").asString()).isEqualTo(endpointHealthKey.endpointId().toString());
        Assertions.assertThat(jsonNode.get("state").asString()).isEqualTo("UNHEALTHY");
        Assertions.assertThat(jsonNode.get("transitionedAt").asString()).isEqualTo("2026-01-01T12:00:05Z");
        Assertions.assertThat(jsonNode.get("newestAttemptedAt").asString()).isEqualTo("2026-01-01T12:00:06Z");
        Assertions.assertThat(jsonNode.get("consecutiveFailures").asInt()).isEqualTo(6);
        Assertions.assertThat(jsonNode.get("consecutiveSuccesses").asInt()).isZero();
    }

    private static void assertItemShape(JsonNode itemJsonNode, boolean invalid) {
        if (invalid) {
            Assertions.assertThat(itemJsonNode.propertyNames()).containsExactlyInAnyOrder("tenantId", "endpointId", "invalid");
            Assertions.assertThat(itemJsonNode.get("invalid").asBoolean()).isTrue();
            return;
        }
        Assertions.assertThat(itemJsonNode.propertyNames()).containsExactlyInAnyOrder("tenantId", "endpointId", "state", "transitionedAt", "newestAttemptedAt", "consecutiveFailures", "consecutiveSuccesses");
    }

    private static void assertEmptyPage(JsonNode pageJsonNode) {
        Assertions.assertThat(pageJsonNode.propertyNames()).containsExactly("items");
        Assertions.assertThat(pageJsonNode.get("items").values()).isEmpty();
    }

    private static UUID endpointId(JsonNode itemJsonNode) {
        return UUID.fromString(itemJsonNode.get("endpointId").asString());
    }

    private static List<UUID> endpointIdsOf(List<JsonNode> itemJsonNodes) {
        return itemJsonNodes.stream().map(EndpointHealthApiIntegrationTests::endpointId).toList();
    }

    private static Set<UUID> endpointIds(List<EndpointHealthKey> endpointHealthKeys) {
        return new HashSet<>(endpointHealthKeys.stream().map(EndpointHealthKey::endpointId).toList());
    }

    @SafeVarargs
    private static Set<UUID> union(Set<UUID>... endpointIdSets) {
        Set<UUID> endpointIds = new HashSet<>();
        for (Set<UUID> endpointIdSet : endpointIdSets) {
            endpointIds.addAll(endpointIdSet);
        }
        return endpointIds;
    }

    private static EndpointHealthKey newKey(UUID tenantId) {
        return new EndpointHealthKey(tenantId, UUID.randomUUID());
    }
}
