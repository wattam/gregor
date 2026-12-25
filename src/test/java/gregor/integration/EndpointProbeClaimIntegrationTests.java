package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.session.Request;
import gregor.avro.WebhookEvent;
import gregor.dto.DeferralTarget;
import gregor.entity.CircuitBreakerState;
import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointProbeClaim;
import gregor.repository.EndpointCircuitBreakerRepository;
import gregor.service.EndpointProbeClaimService;
import io.micrometer.core.instrument.MeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

// The default cooldown of one minute is also the hold of each claim.
class EndpointProbeClaimIntegrationTests {

    private static final Instant FIRST_ATTEMPTED_AT = LiveEndpointHealthApplication.FIRST_ATTEMPTED_AT;
    private static final Instant OPENED_AT = Instant.parse("2026-01-01T12:00:04Z");
    private static final Instant OPEN_UNTIL = Instant.parse("2026-01-01T12:01:04Z");
    private static final String PROBE_COUNTER_NAME = "gregor.endpoint.circuit.breaker.probes";

    private final AtomicReference<Instant> currentInstantReference = new AtomicReference<>(OPEN_UNTIL);
    private final Clock clock = Mockito.mock(Clock.class);

    @BeforeEach
    void useTheControlledTime() {
        Mockito.when(this.clock.instant()).thenAnswer(_ -> this.currentInstantReference.get());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void concurrentClaimersGetExactlyTheLimitWithoutAffectingOtherKeys(int maximumProbes) throws Exception {
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(this.clock, bean -> bean, "--gregor.webhook.circuit-breaker.half-open-maximum-probes=" + maximumProbes)) {
            EndpointHealthKey endpointHealthKey = storeHalfOpenBreaker(application, newKey());
            Queue<Optional<DeferralTarget>> deferralTargets = new ConcurrentLinkedQueue<>();

            ConcurrentWrites.overlap(IntStream.range(0, 5).<Runnable>mapToObj(_ -> () -> deferralTargets.add(claim(application, endpointHealthKey, event()))).toArray(Runnable[]::new));

            Assertions.assertThat(deferralTargets).hasSize(5);
            Assertions.assertThat(deferralTargets.stream().filter(Optional::isEmpty)).hasSize(maximumProbes);
            Assertions.assertThat(deferralTargets.stream().flatMap(Optional::stream)).hasSize(5 - maximumProbes).containsOnly(new DeferralTarget(OPEN_UNTIL, OPEN_UNTIL.plusSeconds(60)));
            EndpointCircuitBreaker claimedEndpointCircuitBreaker = findBreaker(application, endpointHealthKey);
            Assertions.assertThat(claimedEndpointCircuitBreaker.probeClaims()).hasSize(maximumProbes);
            Assertions.assertThat(claimedEndpointCircuitBreaker.withProbeClaims(List.of())).isEqualTo(open(endpointHealthKey, 1L + maximumProbes));
            Assertions.assertThat(application.get(MeterRegistry.class).get(PROBE_COUNTER_NAME).counter().count()).isEqualTo(maximumProbes);
            Assertions.assertThat(application.get(MeterRegistry.class).find("gregor.endpoint.circuit.breaker.transitions").counters()).isEmpty();

            for (EndpointHealthKey otherEndpointHealthKey : List.of(new EndpointHealthKey(UUID.randomUUID(), endpointHealthKey.endpointId()), new EndpointHealthKey(endpointHealthKey.tenantId(), UUID.randomUUID()))) {
                Assertions.assertThat(claim(application, storeHalfOpenBreaker(application, otherEndpointHealthKey), event())).isEmpty();
                Assertions.assertThat(findBreaker(application, otherEndpointHealthKey).probeClaims()).hasSize(1);
            }
            Assertions.assertThat(findBreaker(application, endpointHealthKey)).isEqualTo(claimedEndpointCircuitBreaker);
        }
    }

    @Test
    void confirmsAnAppliedClaimWithALostResultWithoutASecondClaim() {
        AtomicBoolean loseResult = new AtomicBoolean();
        Answer<Object> lostResult = invocation -> {
            Object resultSet = invocation.callRealMethod();
            if (loseResult.compareAndSet(true, false)) {
                throw new DriverTimeoutException("private driver detail");
            }
            return resultSet;
        };
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(this.clock, bean -> interceptWrites(bean, lostResult))) {
            EndpointHealthKey endpointHealthKey = storeHalfOpenBreaker(application, newKey());
            WebhookEvent webhookEvent = event();

            loseResult.set(true);
            Assertions.assertThat(claim(application, endpointHealthKey, webhookEvent)).isEmpty();

            Assertions.assertThat(loseResult.get()).as("the write result was lost").isFalse();
            Assertions.assertThat(findBreaker(application, endpointHealthKey).revision()).isEqualTo(2L);
            assertClaims(application, endpointHealthKey, Map.of(webhookEvent.getEventId(), OPEN_UNTIL.plusSeconds(60)));
        }
    }

    // The claim completes after the evaluation has read the breaker and before the transition is written.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aTransitionKeepsAClaimThatOvertakesIt(boolean succeeded) {
        AtomicReference<Runnable> overtakingRunnableReference = new AtomicReference<>();
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(this.clock, bean -> interceptWrites(bean, overtakenBy(overtakingRunnableReference)))) {
            EndpointHealthKey endpointHealthKey = newKey();
            WebhookEvent webhookEvent = event();
            application.project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);
            overtakingRunnableReference.set(() -> Assertions.assertThat(claim(application, endpointHealthKey, webhookEvent)).isEmpty());

            application.project(endpointHealthKey, UUID.randomUUID(), succeeded, OPEN_UNTIL);

            Assertions.assertThat(overtakingRunnableReference.get()).as("the claim ran").isNull();
            Assertions.assertThat(findBreaker(application, endpointHealthKey).withProbeClaims(List.of())).isEqualTo(transitioned(endpointHealthKey, 3L, succeeded));
            assertClaims(application, endpointHealthKey, Map.of(webhookEvent.getEventId(), OPEN_UNTIL.plusSeconds(60)));
        }
    }

    // The transition completes after the second claim has read the breaker and before that claim is written.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aClaimFollowsATransitionThatOvertakesIt(boolean succeeded) {
        AtomicReference<Runnable> overtakingRunnableReference = new AtomicReference<>();
        try (
                LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(
                        this.clock,
                        bean -> interceptWrites(bean, overtakenBy(overtakingRunnableReference)),
                        "--gregor.webhook.circuit-breaker.half-open-maximum-probes=2"
                )
        ) {
            EndpointHealthKey endpointHealthKey = newKey();
            WebhookEvent claimedWebhookEvent = event();
            application.project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);
            Assertions.assertThat(claim(application, endpointHealthKey, claimedWebhookEvent)).isEmpty();
            overtakingRunnableReference.set(() -> application.project(endpointHealthKey, UUID.randomUUID(), succeeded, OPEN_UNTIL));

            Optional<DeferralTarget> deferralTarget = claim(application, endpointHealthKey, event());

            Assertions.assertThat(overtakingRunnableReference.get()).as("the transition ran").isNull();
            Assertions.assertThat(deferralTarget).isEqualTo(succeeded ? Optional.empty() : Optional.of(new DeferralTarget(OPEN_UNTIL, OPEN_UNTIL.plusSeconds(60))));
            Assertions.assertThat(findBreaker(application, endpointHealthKey).withProbeClaims(List.of())).isEqualTo(transitioned(endpointHealthKey, 3L, succeeded));
            assertClaims(application, endpointHealthKey, Map.of(claimedWebhookEvent.getEventId(), OPEN_UNTIL.plusSeconds(60)));
        }
    }

    @Test
    void keepsStoredExpiriesAfterARestartWithAnotherCooldownAndALowerLimit() {
        EndpointHealthKey endpointHealthKey = newKey();
        WebhookEvent firstWebhookEvent = event();
        WebhookEvent secondWebhookEvent = event();
        WebhookEvent laterWebhookEvent = event();
        Map<String, Object> storedRow;
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(this.clock, bean -> bean, "--gregor.webhook.circuit-breaker.half-open-maximum-probes=2")) {
            storeHalfOpenBreaker(application, endpointHealthKey);
            Assertions.assertThat(claim(application, endpointHealthKey, firstWebhookEvent)).isEmpty();
            this.currentInstantReference.set(OPEN_UNTIL.plusSeconds(10));
            Assertions.assertThat(claim(application, endpointHealthKey, secondWebhookEvent)).isEmpty();
            storedRow = application.rows().circuitBreakerRow(endpointHealthKey);
        }
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(this.clock, bean -> bean, "--gregor.webhook.circuit-breaker.cooldown=10m")) {
            Instant restartedAt = OPEN_UNTIL.plusSeconds(20);
            this.currentInstantReference.set(restartedAt);

            Assertions.assertThat(claim(application, endpointHealthKey, laterWebhookEvent)).contains(new DeferralTarget(restartedAt, OPEN_UNTIL.plusSeconds(70)));
            Assertions.assertThat(claim(application, endpointHealthKey, firstWebhookEvent)).contains(new DeferralTarget(restartedAt, OPEN_UNTIL.plusSeconds(60)));
            Assertions.assertThat(application.rows().circuitBreakerRow(endpointHealthKey)).isEqualTo(storedRow);
            assertClaims(application, endpointHealthKey, Map.of(firstWebhookEvent.getEventId(), OPEN_UNTIL.plusSeconds(60), secondWebhookEvent.getEventId(), OPEN_UNTIL.plusSeconds(70)));

            // No probe result was stored, and both claims are expired now.
            this.currentInstantReference.set(OPEN_UNTIL.plusSeconds(70));
            Assertions.assertThat(claim(application, endpointHealthKey, laterWebhookEvent)).isEmpty();
            assertClaims(application, endpointHealthKey, Map.of(laterWebhookEvent.getEventId(), OPEN_UNTIL.plusSeconds(670)));
        }
    }

    // The hold is 10 seconds, because response-timeout plus 5 seconds is longer than the cooldown.
    @Test
    void aFlappingEndpointCountsClaimsFromAnEarlierHalfOpenPeriod() {
        try (LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(this.clock, bean -> bean, "--gregor.webhook.circuit-breaker.cooldown=1s", "--gregor.webhook.response-timeout=5s")) {
            EndpointHealthKey endpointHealthKey = newKey();
            WebhookEvent secondWebhookEvent = event();
            application.project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);

            this.currentInstantReference.set(Instant.parse("2026-01-01T12:00:05Z"));
            Assertions.assertThat(claim(application, endpointHealthKey, event())).isEmpty();
            application.project(endpointHealthKey, "F", Instant.parse("2026-01-01T12:00:05Z"));
            Assertions.assertThat(claim(application, endpointHealthKey, secondWebhookEvent)).contains(new DeferralTarget(Instant.parse("2026-01-01T12:00:05Z"), Instant.parse("2026-01-01T12:00:06Z")));

            this.currentInstantReference.set(Instant.parse("2026-01-01T12:00:06Z"));
            Assertions.assertThat(claim(application, endpointHealthKey, secondWebhookEvent)).contains(new DeferralTarget(Instant.parse("2026-01-01T12:00:06Z"), Instant.parse("2026-01-01T12:00:15Z")));

            this.currentInstantReference.set(Instant.parse("2026-01-01T12:00:15Z"));
            Assertions.assertThat(claim(application, endpointHealthKey, secondWebhookEvent)).isEmpty();
            assertClaims(application, endpointHealthKey, Map.of(secondWebhookEvent.getEventId(), Instant.parse("2026-01-01T12:00:25Z")));

            application.project(endpointHealthKey, "S", Instant.parse("2026-01-01T12:00:15Z"));
            Assertions.assertThat(claim(application, endpointHealthKey, event())).isEmpty();
            Assertions.assertThat(findBreaker(application, endpointHealthKey).state()).isEqualTo(CircuitBreakerState.CLOSED);
            assertClaims(application, endpointHealthKey, Map.of(secondWebhookEvent.getEventId(), Instant.parse("2026-01-01T12:00:25Z")));
        }
    }

    @Test
    void closesOnlyAfterTheConfiguredNumberOfConsecutiveProbeSuccesses() {
        try (
                LiveEndpointHealthApplication application = new LiveEndpointHealthApplication(
                        this.clock,
                        bean -> bean,
                        "--gregor.webhook.circuit-breaker.half-open-success-threshold=2",
                        "--gregor.webhook.circuit-breaker.half-open-maximum-probes=2"
                )
        ) {
            EndpointHealthKey endpointHealthKey = newKey();
            application.project(endpointHealthKey, "FFFFF", FIRST_ATTEMPTED_AT);
            Assertions.assertThat(claim(application, endpointHealthKey, event())).isEmpty();
            application.project(endpointHealthKey, "S", OPEN_UNTIL);
            Assertions.assertThat(findBreaker(application, endpointHealthKey).withProbeClaims(List.of())).isEqualTo(open(endpointHealthKey, 2L));

            Assertions.assertThat(claim(application, endpointHealthKey, event())).isEmpty();
            application.project(endpointHealthKey, "S", OPEN_UNTIL.plusSeconds(1));

            EndpointCircuitBreaker closedEndpointCircuitBreaker = findBreaker(application, endpointHealthKey);
            Assertions.assertThat(closedEndpointCircuitBreaker.withProbeClaims(List.of())).isEqualTo(EndpointCircuitBreakerFixtures.closed(endpointHealthKey, 4L, OPEN_UNTIL.plusSeconds(1)));
            Assertions.assertThat(closedEndpointCircuitBreaker.probeClaims()).hasSize(2);
        }
    }

    private static Optional<DeferralTarget> claim(LiveEndpointHealthApplication application, EndpointHealthKey endpointHealthKey, WebhookEvent webhookEvent) {
        return application.get(EndpointProbeClaimService.class).claim(endpointHealthKey, webhookEvent);
    }

    private static EndpointHealthKey storeHalfOpenBreaker(LiveEndpointHealthApplication application, EndpointHealthKey endpointHealthKey) {
        Assertions.assertThat(application.get(EndpointCircuitBreakerRepository.class).insertIfAbsent(open(endpointHealthKey, 1L))).isTrue();
        return endpointHealthKey;
    }

    private static EndpointCircuitBreaker findBreaker(LiveEndpointHealthApplication application, EndpointHealthKey endpointHealthKey) {
        return application.get(EndpointCircuitBreakerRepository.class).findByKey(endpointHealthKey).orElseThrow();
    }

    private static void assertClaims(LiveEndpointHealthApplication application, EndpointHealthKey endpointHealthKey, Map<String, Instant> expectedExpiries) {
        List<EndpointProbeClaim> endpointProbeClaims = findBreaker(application, endpointHealthKey).probeClaims();
        Assertions.assertThat(endpointProbeClaims).hasSize(expectedExpiries.size()).allSatisfy(endpointProbeClaim -> Assertions.assertThat(expectedExpiries).containsEntry(endpointProbeClaim.eventId(), endpointProbeClaim.expiresAt()));
    }

    private static Object interceptWrites(Object bean, Answer<Object> answer) {
        if (!(bean instanceof CqlSession cqlSession)) {
            return bean;
        }
        CqlSession observedCqlSession = Mockito.spy(cqlSession);
        Mockito.doAnswer(answer).when(observedCqlSession).execute(Mockito.<Request>argThat(request -> request instanceof Statement<?> statement && CassandraTestRows.isCircuitBreakerWrite(statement)), Mockito.any());
        return observedCqlSession;
    }

    private static Answer<Object> overtakenBy(AtomicReference<Runnable> overtakingRunnableReference) {
        return invocation -> {
            Runnable runnable = overtakingRunnableReference.getAndSet(null);
            if (Objects.nonNull(runnable)) {
                runnable.run();
            }
            return invocation.callRealMethod();
        };
    }

    private static EndpointCircuitBreaker transitioned(EndpointHealthKey endpointHealthKey, long revision, boolean succeeded) {
        return succeeded ? EndpointCircuitBreakerFixtures.closed(endpointHealthKey, revision, OPEN_UNTIL) : EndpointCircuitBreakerFixtures.open(endpointHealthKey, revision, OPEN_UNTIL, OPEN_UNTIL.plusSeconds(60));
    }

    private static EndpointCircuitBreaker open(EndpointHealthKey endpointHealthKey, long revision) {
        return EndpointCircuitBreakerFixtures.open(endpointHealthKey, revision, OPENED_AT, OPEN_UNTIL);
    }

    private static WebhookEvent event() {
        return new WebhookEvent(
                UUID.randomUUID().toString(),
                "probe.test",
                CassandraTestRows.TENANT_ID.toString(),
                CassandraTestRows.ENDPOINT_ID.toString(),
                Instant.parse("2026-01-01T11:00:00Z"),
                ByteBuffer.wrap(new byte[]{0x7b, 0x7d}),
                0,
                null,
                0,
                0,
                0,
                null
        );
    }

    private static EndpointHealthKey newKey() {
        return new EndpointHealthKey(UUID.randomUUID(), UUID.randomUUID());
    }
}
