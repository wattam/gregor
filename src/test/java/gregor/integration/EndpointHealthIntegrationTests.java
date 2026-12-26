package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.DeliveryAttempt;
import gregor.avro.DeliveryAttemptFixtures;
import gregor.avro.DeliveryFailureDetails;
import gregor.avro.DeliveryFailureType;
import gregor.dto.DeliveryKey;
import gregor.dto.DeliveryOutcome;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import gregor.repository.DeliveryAttemptRepository;
import gregor.repository.EndpointHealthRepository;
import gregor.service.DeliveryAttemptPersistenceService;
import org.apache.commons.lang3.StringUtils;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.context.ConfigurableApplicationContext;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

class EndpointHealthIntegrationTests {

    private static final Instant ATTEMPTED_AT = Instant.parse("2026-01-01T12:00:00.123Z");

    @Test
    void readsBackInsertedAndReplacedRecordsWithoutTtl() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            EndpointHealthRepository endpointHealthRepository = applicationContext.getBean(EndpointHealthRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            EndpointHealthKey endpointHealthKey = newKey();
            EndpointHealthSignal withoutOptionalFields = new EndpointHealthSignal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT, DeliveryOutcome.PERMANENT_FAILURE, null, null);
            EndpointHealthSignal withOptionalFields = new EndpointHealthSignal(UUID.randomUUID(), 1, 2, ATTEMPTED_AT.plusMillis(1), DeliveryOutcome.RETRYABLE_FAILURE, 503, "HTTP_FAILURE");
            EndpointHealth insertedEndpointHealth = EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.DEGRADED, ATTEMPTED_AT, 1, 0, List.of(withoutOptionalFields));
            // The run started before the oldest retained signal, so the stored value cannot come from the signals.
            Instant failingSince = ATTEMPTED_AT.minus(Duration.ofHours(30));
            EndpointHealth replacedEndpointHealth = new EndpointHealth(endpointHealthKey, 2L, EndpointHealthState.DEGRADED, ATTEMPTED_AT, ATTEMPTED_AT.plusMillis(1), failingSince, 2, 0, List.of(withoutOptionalFields, withOptionalFields));
            EndpointHealth recoveredEndpointHealth = healthyRecord(endpointHealthKey, 3L);
            Assertions.assertThat(endpointHealthRepository.findByKey(endpointHealthKey)).isEmpty();

            Assertions.assertThat(endpointHealthRepository.insertIfAbsent(insertedEndpointHealth)).isTrue();
            Assertions.assertThat(endpointHealthRepository.findByKey(endpointHealthKey)).contains(insertedEndpointHealth);
            Assertions.assertThat(cassandraTestRows.healthRow(endpointHealthKey)).containsEntry("ttl", null);

            Assertions.assertThat(endpointHealthRepository.replace(replacedEndpointHealth, 1L)).isTrue();
            Assertions.assertThat(endpointHealthRepository.findByKey(endpointHealthKey)).contains(replacedEndpointHealth);
            Assertions.assertThat(cassandraTestRows.healthRow(endpointHealthKey)).containsEntry("ttl", null).containsEntry("failing_since", failingSince);

            Assertions.assertThat(endpointHealthRepository.replace(recoveredEndpointHealth, 2L)).isTrue();
            Assertions.assertThat(endpointHealthRepository.findByKey(endpointHealthKey)).contains(recoveredEndpointHealth);
            Assertions.assertThat(cassandraTestRows.healthRow(endpointHealthKey)).containsEntry("failing_since", null);
        }
    }

    @Test
    void readsSeriallyAndWritesConditionallyWithTheRequiredRequestPolicies() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), bean -> bean instanceof CqlSession cqlSession ? Mockito.spy(cqlSession) : bean)) {
            EndpointHealthRepository endpointHealthRepository = applicationContext.getBean(EndpointHealthRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            Assertions.assertThat(endpointHealthRepository.insertIfAbsent(healthyRecord(endpointHealthKey, 1L))).isTrue();
            Assertions.assertThat(endpointHealthRepository.replace(healthyRecord(endpointHealthKey, 2L), 1L)).isTrue();
            Assertions.assertThat(endpointHealthRepository.findByKey(endpointHealthKey)).isPresent();

            List<Statement<?>> statements = CassandraTestRows.observedStatements(applicationContext.getBean(CqlSession.class));
            Assertions.assertThat(statements.stream().filter(CassandraTestRows::isHealthWrite).toList()).hasSize(2).allSatisfy(statement -> {
                Assertions.assertThat(statement.getConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_QUORUM);
                Assertions.assertThat(statement.getSerialConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_SERIAL);
                Assertions.assertThat(statement.isIdempotent()).isFalse();
                Assertions.assertThat(statement.isTracing()).isFalse();
            });
            Assertions.assertThat(statements.stream().filter(CassandraTestRows::isHealthSelect).toList()).singleElement().satisfies(statement -> {
                Assertions.assertThat(statement.getConsistencyLevel()).isEqualTo(DefaultConsistencyLevel.LOCAL_SERIAL);
                Assertions.assertThat(statement.isIdempotent()).isFalse();
                Assertions.assertThat(statement.isTracing()).isFalse();
            });
        }
    }

    @Test
    void rejectsWritesForAnExistingRecordAStaleRevisionAndAnAbsentRecord() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            EndpointHealthRepository endpointHealthRepository = applicationContext.getBean(EndpointHealthRepository.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            EndpointHealthKey endpointHealthKey = newKey();
            Assertions.assertThat(endpointHealthRepository.insertIfAbsent(healthyRecord(endpointHealthKey, 5L))).isTrue();
            Map<String, Object> storedRow = cassandraTestRows.healthRow(endpointHealthKey);

            Assertions.assertThat(endpointHealthRepository.insertIfAbsent(healthyRecord(endpointHealthKey, 1L))).isFalse();
            Assertions.assertThat(endpointHealthRepository.replace(healthyRecord(endpointHealthKey, 5L), 4L)).isFalse();
            Assertions.assertThat(cassandraTestRows.healthRow(endpointHealthKey)).isEqualTo(storedRow);

            EndpointHealthKey absentEndpointHealthKey = newKey();
            Assertions.assertThat(endpointHealthRepository.replace(healthyRecord(absentEndpointHealthKey, 2L), 1L)).isFalse();
            Assertions.assertThat(cassandraTestRows.healthRows(absentEndpointHealthKey)).isEmpty();
        }
    }

    @Test
    void overlappingProjectionsForOneEndpointRetainEverySignal() throws Exception {
        AtomicReference<CountDownLatch> readsReached = new AtomicReference<>(new CountDownLatch(0));
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), bean -> gateHealthReads(bean, readsReached))) {
            DeliveryAttemptPersistenceService deliveryAttemptPersistenceService = applicationContext.getBean(DeliveryAttemptPersistenceService.class);
            EndpointHealthRepository endpointHealthRepository = applicationContext.getBean(EndpointHealthRepository.class);
            EndpointHealthKey endpointHealthKey = newKey();
            List<EndpointHealthSignal> endpointHealthSignals = List.of(signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED), signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT.plusSeconds(1), DeliveryOutcome.RETRYABLE_FAILURE), signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT.plusSeconds(2), DeliveryOutcome.RETRYABLE_FAILURE), signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT.plusSeconds(3), DeliveryOutcome.RETRYABLE_FAILURE));

            // The first round races to insert the record. The second round races to replace it.
            for (int first = 0; first < endpointHealthSignals.size(); first += 2) {
                DeliveryAttempt firstDeliveryAttempt = attempt(endpointHealthKey, endpointHealthSignals.get(first));
                DeliveryAttempt secondDeliveryAttempt = attempt(endpointHealthKey, endpointHealthSignals.get(first + 1));
                readsReached.set(new CountDownLatch(2));
                ConcurrentWrites.overlap(() -> deliveryAttemptPersistenceService.persist(firstDeliveryAttempt), () -> deliveryAttemptPersistenceService.persist(secondDeliveryAttempt));
                EndpointHealth endpointHealth = endpointHealthRepository.findByKey(endpointHealthKey).orElseThrow();
                Assertions.assertThat(endpointHealth.signals()).containsExactlyElementsOf(endpointHealthSignals.subList(0, first + 2));
                Assertions.assertThat(endpointHealth.revision()).isEqualTo(first + 2L);
            }
            EndpointHealth endpointHealth = endpointHealthRepository.findByKey(endpointHealthKey).orElseThrow();
            Assertions.assertThat(endpointHealth.state()).isEqualTo(EndpointHealthState.DEGRADED);
            Assertions.assertThat(endpointHealth.consecutiveFailures()).isEqualTo(3);
        }
    }

    // Holds each of the first two reads until both have completed, so both writers start from the same record.
    private static Object gateHealthReads(Object bean, AtomicReference<CountDownLatch> readsReached) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession observedSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(invocation -> {
            Object resultSet = invocation.callRealMethod();
            CountDownLatch countDownLatch = readsReached.get();
            countDownLatch.countDown();
            Assertions.assertThat(countDownLatch.await(10, TimeUnit.SECONDS)).as("both projections read the record").isTrue();
            return resultSet;
        }).when(observedSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isHealthSelect(statement)), Mockito.any());
        return observedSession;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void resolvesAnAppliedWriteWithALostResultWithoutASecondChange(boolean recordExists) {
        AtomicBoolean loseResult = new AtomicBoolean();
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d", Clock.systemUTC(), bean -> loseHealthWriteResult(bean, loseResult))) {
            DeliveryAttemptPersistenceService deliveryAttemptPersistenceService = applicationContext.getBean(DeliveryAttemptPersistenceService.class);
            EndpointHealthKey endpointHealthKey = newKey();
            List<EndpointHealthSignal> expectedEndpointHealthSignals = new ArrayList<>();
            if (recordExists) {
                EndpointHealthSignal storedEndpointHealthSignal = signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED);
                deliveryAttemptPersistenceService.persist(attempt(endpointHealthKey, storedEndpointHealthSignal));
                expectedEndpointHealthSignals.add(storedEndpointHealthSignal);
            }
            EndpointHealthSignal endpointHealthSignal = signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT.plusSeconds(1), DeliveryOutcome.SUCCEEDED);
            expectedEndpointHealthSignals.add(endpointHealthSignal);

            loseResult.set(true);
            deliveryAttemptPersistenceService.persist(attempt(endpointHealthKey, endpointHealthSignal));

            Assertions.assertThat(loseResult.get()).as("the write result was lost").isFalse();
            EndpointHealth endpointHealth = applicationContext.getBean(EndpointHealthRepository.class).findByKey(endpointHealthKey).orElseThrow();
            Assertions.assertThat(endpointHealth.signals()).containsExactlyElementsOf(expectedEndpointHealthSignals);
            Assertions.assertThat(endpointHealth.revision()).isEqualTo(recordExists ? 2L : 1L);
            long healthWrites = CassandraTestRows.observedStatements(applicationContext.getBean(CqlSession.class)).stream().filter(CassandraTestRows::isHealthWrite).count();
            Assertions.assertThat(healthWrites).isEqualTo(recordExists ? 2L : 1L);
        }
    }

    private static Object loseHealthWriteResult(Object bean, AtomicBoolean loseResult) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession faultingSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(invocation -> {
            Object resultSet = invocation.callRealMethod();
            if (loseResult.compareAndSet(true, false)) {
                throw new DriverTimeoutException("private driver detail");
            }
            return resultSet;
        }).when(faultingSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isHealthWrite(statement)), Mockito.any());
        return faultingSession;
    }

    @Test
    void duplicateAndDroppedAttemptsLeaveTheWholeRecordUnchanged() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            DeliveryAttemptPersistenceService deliveryAttemptPersistenceService = applicationContext.getBean(DeliveryAttemptPersistenceService.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            EndpointHealthKey endpointHealthKey = newKey();
            UUID eventId = UUID.randomUUID();
            DeliveryAttempt firstDeliveryAttempt = DeliveryAttempt.newBuilder(attempt(endpointHealthKey, signal(eventId, 0, 1, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE))).setHttpStatus(503).setDetails(new DeliveryFailureDetails(DeliveryFailureType.HTTP_FAILURE, null)).build();
            DeliveryAttempt conflictingDeliveryAttempt = DeliveryAttempt.newBuilder(attempt(endpointHealthKey, signal(eventId, 0, 1, ATTEMPTED_AT.plusSeconds(60), DeliveryOutcome.SUCCEEDED))).setHttpStatus(204).build();
            UUID droppedEventId = UUID.randomUUID();
            DeliveryAttempt droppedDeliveryAttempt = attempt(endpointHealthKey, signal(droppedEventId, 0, 1, ATTEMPTED_AT.minus(Duration.ofHours(24)).minusMillis(1), DeliveryOutcome.SUCCEEDED));

            deliveryAttemptPersistenceService.persist(firstDeliveryAttempt);
            Map<String, Object> healthRow = cassandraTestRows.healthRow(endpointHealthKey);
            List<Map<String, Object>> auditRows = cassandraTestRows.attempts(deliveryKey(endpointHealthKey, eventId), "*");
            Assertions.assertThat(applicationContext.getBean(EndpointHealthRepository.class).findByKey(endpointHealthKey)).contains(EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.DEGRADED, ATTEMPTED_AT, 1, 0, List.of(new EndpointHealthSignal(eventId, 0, 1, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE, 503, "HTTP_FAILURE"))));

            for (DeliveryAttempt deliveryAttempt : List.of(firstDeliveryAttempt, conflictingDeliveryAttempt, droppedDeliveryAttempt)) {
                deliveryAttemptPersistenceService.persist(deliveryAttempt);
                Assertions.assertThat(cassandraTestRows.healthRow(endpointHealthKey)).isEqualTo(healthRow);
            }
            Assertions.assertThat(cassandraTestRows.attempts(deliveryKey(endpointHealthKey, eventId), "*")).isEqualTo(auditRows);
            Assertions.assertThat(cassandraTestRows.attempts(deliveryKey(endpointHealthKey, droppedEventId), "attempt_number")).hasSize(1);
        }
    }

    @Test
    void projectsTheStoredAuditWhenOnlyItsHealthUpdateIsMissing() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            EndpointHealthKey endpointHealthKey = newKey();
            EndpointHealthSignal storedEndpointHealthSignal = signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE);
            applicationContext.getBean(DeliveryAttemptRepository.class).insertIfAbsent(EndpointHealthFixtures.storedAttempt(endpointHealthKey, storedEndpointHealthSignal, Map.of()));
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
            Assertions.assertThat(cassandraTestRows.healthRows(endpointHealthKey)).isEmpty();

            EndpointHealthSignal conflictingEndpointHealthSignal = signal(storedEndpointHealthSignal.eventId(), 0, 1, ATTEMPTED_AT.plusSeconds(60), DeliveryOutcome.SUCCEEDED);
            applicationContext.getBean(DeliveryAttemptPersistenceService.class).persist(attempt(endpointHealthKey, conflictingEndpointHealthSignal));

            Assertions.assertThat(applicationContext.getBean(EndpointHealthRepository.class).findByKey(endpointHealthKey)).contains(EndpointHealthFixtures.health(endpointHealthKey, 1L, EndpointHealthState.DEGRADED, ATTEMPTED_AT, 1, 0, List.of(storedEndpointHealthSignal)));
        }
    }

    @Test
    void separatesRetriesAndGenerationsAndIsolatesTenantsAndEndpoints() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            DeliveryAttemptPersistenceService deliveryAttemptPersistenceService = applicationContext.getBean(DeliveryAttemptPersistenceService.class);
            EndpointHealthRepository endpointHealthRepository = applicationContext.getBean(EndpointHealthRepository.class);
            UUID eventId = UUID.randomUUID();
            EndpointHealthKey endpointHealthKey = newKey();
            EndpointHealthKey otherTenantKey = new EndpointHealthKey(UUID.randomUUID(), endpointHealthKey.endpointId());
            EndpointHealthKey otherEndpointKey = new EndpointHealthKey(endpointHealthKey.tenantId(), UUID.randomUUID());
            // A replay generation can reuse an attempt number.
            List<EndpointHealthSignal> endpointHealthSignals = List.of(signal(eventId, 0, 1, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE), signal(eventId, 0, 2, ATTEMPTED_AT.plusSeconds(60), DeliveryOutcome.PERMANENT_FAILURE), signal(eventId, 1, 2, ATTEMPTED_AT.plusSeconds(120), DeliveryOutcome.RETRYABLE_FAILURE));
            EndpointHealthSignal successfulEndpointHealthSignal = signal(eventId, 0, 1, ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED);

            endpointHealthSignals.forEach(endpointHealthSignal -> deliveryAttemptPersistenceService.persist(attempt(endpointHealthKey, endpointHealthSignal)));
            deliveryAttemptPersistenceService.persist(attempt(otherTenantKey, successfulEndpointHealthSignal));
            deliveryAttemptPersistenceService.persist(attempt(otherEndpointKey, successfulEndpointHealthSignal));

            Assertions.assertThat(endpointHealthRepository.findByKey(endpointHealthKey)).contains(EndpointHealthFixtures.health(endpointHealthKey, 3L, EndpointHealthState.DEGRADED, ATTEMPTED_AT, 3, 0, endpointHealthSignals));
            for (EndpointHealthKey otherKey : List.of(otherTenantKey, otherEndpointKey)) {
                Assertions.assertThat(endpointHealthRepository.findByKey(otherKey)).contains(EndpointHealthFixtures.health(otherKey, 1L, EndpointHealthState.HEALTHY, ATTEMPTED_AT, 0, 1, List.of(successfulEndpointHealthSignal)));
            }
        }
    }

    @Test
    void projectsAttemptsWithExtremeAndNegativeCounters() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            EndpointHealthKey endpointHealthKey = newKey();
            UUID eventId = UUID.randomUUID();
            List<EndpointHealthSignal> endpointHealthSignals = List.of(signal(eventId, Integer.MIN_VALUE, Integer.MIN_VALUE, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE), signal(eventId, -1, -1, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE), signal(eventId, Integer.MAX_VALUE, Integer.MAX_VALUE, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE));
            DeliveryAttemptPersistenceService deliveryAttemptPersistenceService = applicationContext.getBean(DeliveryAttemptPersistenceService.class);

            endpointHealthSignals.reversed().forEach(endpointHealthSignal -> deliveryAttemptPersistenceService.persist(attempt(endpointHealthKey, endpointHealthSignal)));

            Assertions.assertThat(applicationContext.getBean(EndpointHealthRepository.class).findByKey(endpointHealthKey).orElseThrow().signals()).containsExactlyElementsOf(endpointHealthSignals);
        }
    }

    // One application start serves every mutation. Each mutation uses its own endpoint.
    @Test
    void failsForEveryMissingOrInvalidFieldWithoutChangingTheRecord() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            EndpointHealthRepository endpointHealthRepository = applicationContext.getBean(EndpointHealthRepository.class);
            DeliveryAttemptPersistenceService deliveryAttemptPersistenceService = applicationContext.getBean(DeliveryAttemptPersistenceService.class);
            CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);

            EndpointHealthKey readableEndpointHealthKey = newKey();
            Assertions.assertThat(endpointHealthRepository.insertIfAbsent(healthyRecord(readableEndpointHealthKey, 1L))).isTrue();
            cassandraTestRows.mutateHealth(readableEndpointHealthKey, "signals = " + signalsLiteral(Map.of()));
            Assertions.assertThat(endpointHealthRepository.findByKey(readableEndpointHealthKey)).as("a signal without optional fields is readable").isPresent();

            for (String mutation : unreadableMutations()) {
                EndpointHealthKey endpointHealthKey = newKey();
                Assertions.assertThat(endpointHealthRepository.insertIfAbsent(healthyRecord(endpointHealthKey, 1L))).isTrue();
                cassandraTestRows.mutateHealth(endpointHealthKey, mutation);
                Map<String, Object> unreadableRow = cassandraTestRows.healthRow(endpointHealthKey);

                assertNotConfirmed(mutation, () -> endpointHealthRepository.findByKey(endpointHealthKey));
                assertNotConfirmed(mutation, () -> deliveryAttemptPersistenceService.persist(attempt(endpointHealthKey, signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT.plusSeconds(1), DeliveryOutcome.SUCCEEDED))));
                Assertions.assertThat(cassandraTestRows.healthRow(endpointHealthKey)).as(mutation).isEqualTo(unreadableRow);
            }
        }
    }

    // Representative rules only. EndpointHealthPolicyTests covers each rule.
    @Test
    void failsForNewAndDuplicateAttemptsWithoutChangingAnInconsistentRecord() {
        try (ConfigurableApplicationContext applicationContext = LiveTestApplication.start("30d")) {
            String storedSignal = StringUtils.substringBetween(signalsLiteral(Map.of()), "[", "]");
            for (String mutation : List.of("consecutive_failures = -1", "state = 'UNHEALTHY'", "transitioned_at = '2026-01-01T12:00:00.124Z'", "signals = [" + storedSignal + ", " + storedSignal + "]", "failing_since = '2026-01-01T12:00:00.123Z'")) {
                assertInconsistent(applicationContext, healthyRecord(newKey(), 1L), mutation);
            }
            for (String mutation : List.of("failing_since = null", "failing_since = '2026-01-01T12:00:00.124Z'")) {
                assertInconsistent(applicationContext, EndpointHealthFixtures.health(newKey(), 1L, EndpointHealthState.DEGRADED, ATTEMPTED_AT, 1, 0, List.of(signal(new UUID(0L, 1L), 0, 1, ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE))), mutation);
            }
        }
    }

    private static void assertInconsistent(ConfigurableApplicationContext applicationContext, EndpointHealth endpointHealth, String mutation) {
        EndpointHealthRepository endpointHealthRepository = applicationContext.getBean(EndpointHealthRepository.class);
        CassandraTestRows cassandraTestRows = LiveTestApplication.rows(applicationContext);
        EndpointHealthKey endpointHealthKey = endpointHealth.endpointHealthKey();
        Assertions.assertThat(endpointHealthRepository.insertIfAbsent(endpointHealth)).isTrue();
        cassandraTestRows.mutateHealth(endpointHealthKey, mutation);
        Map<String, Object> inconsistentRow = cassandraTestRows.healthRow(endpointHealthKey);
        EndpointHealthSignal duplicateEndpointHealthSignal = endpointHealthRepository.findByKey(endpointHealthKey).orElseThrow().signals().getLast();
        EndpointHealthSignal newEndpointHealthSignal = signal(UUID.randomUUID(), 0, 1, ATTEMPTED_AT.plusSeconds(1), DeliveryOutcome.SUCCEEDED);

        for (EndpointHealthSignal endpointHealthSignal : List.of(newEndpointHealthSignal, duplicateEndpointHealthSignal)) {
            assertNotConfirmed(mutation, () -> applicationContext.getBean(DeliveryAttemptPersistenceService.class).persist(attempt(endpointHealthKey, endpointHealthSignal)));
            Assertions.assertThat(cassandraTestRows.healthRow(endpointHealthKey)).as(mutation).isEqualTo(inconsistentRow);
        }
    }

    private static List<String> unreadableMutations() {
        List<String> mutations = new ArrayList<>(List.of("revision = null", "revision = 0", "revision = -1", "state = null", "state = 'UNKNOWN'", "transitioned_at = null", "newest_attempted_at = null", "consecutive_failures = null", "consecutive_successes = null", "signals = null", "signals = []", "signals = " + signalsLiteral(Map.of("outcome", "'UNKNOWN'"))));
        for (String fieldName : List.of("event_id", "replay_count", "attempt_number", "attempted_at", "outcome")) {
            mutations.add("signals = " + signalsLiteral(Map.of(fieldName, "")));
        }
        return mutations;
    }

    // An empty override omits the field, which Cassandra stores as null.
    private static String signalsLiteral(Map<String, String> fieldOverrides) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("event_id", "00000000-0000-0000-0000-000000000010");
        fields.put("replay_count", "0");
        fields.put("attempt_number", "1");
        fields.put("attempted_at", "'2026-01-01T12:00:00.123Z'");
        fields.put("outcome", "'SUCCEEDED'");
        fields.putAll(fieldOverrides);
        return fields.entrySet().stream().filter(field -> !StringUtils.isEmpty(field.getValue())).map(field -> field.getKey() + ": " + field.getValue()).collect(Collectors.joining(", ", "[{", "}]"));
    }

    private static void assertNotConfirmed(String description, Runnable call) {
        Assertions.assertThatThrownBy(call::run).as(description).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Endpoint health persistence not confirmed").hasNoCause().satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }

    private static EndpointHealthKey newKey() {
        return new EndpointHealthKey(UUID.randomUUID(), UUID.randomUUID());
    }

    private static DeliveryKey deliveryKey(EndpointHealthKey endpointHealthKey, UUID eventId) {
        return new DeliveryKey(endpointHealthKey.tenantId(), eventId, endpointHealthKey.endpointId());
    }

    private static EndpointHealth healthyRecord(EndpointHealthKey endpointHealthKey, long revision) {
        return EndpointHealthFixtures.health(endpointHealthKey, revision, EndpointHealthState.HEALTHY, ATTEMPTED_AT, 0, 1, List.of(signal(new UUID(0L, 1L), 0, 1, ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED)));
    }

    private static EndpointHealthSignal signal(UUID eventId, int replayCount, int attemptNumber, Instant attemptedAt, DeliveryOutcome deliveryOutcome) {
        return new EndpointHealthSignal(eventId, replayCount, attemptNumber, attemptedAt, deliveryOutcome, null, null);
    }

    private static DeliveryAttempt attempt(EndpointHealthKey endpointHealthKey, EndpointHealthSignal endpointHealthSignal) {
        return DeliveryAttempt.newBuilder(DeliveryAttemptFixtures.attempt(UUID.randomUUID().toString(), endpointHealthSignal.eventId().toString(), endpointHealthSignal.attemptNumber(), null)).setTenantId(endpointHealthKey.tenantId().toString()).setEndpointId(endpointHealthKey.endpointId().toString()).setReplayCount(endpointHealthSignal.replayCount()).setAttemptedAt(endpointHealthSignal.attemptedAt()).setOutcome(gregor.avro.DeliveryOutcome.valueOf(endpointHealthSignal.outcome().name())).build();
    }
}
