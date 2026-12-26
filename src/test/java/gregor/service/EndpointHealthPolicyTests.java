package gregor.service;

import gregor.dto.DeliveryOutcome;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import org.assertj.core.api.Assertions;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;

class EndpointHealthPolicyTests {

    private static final Instant NEWEST_ATTEMPTED_AT = Instant.parse("2026-01-02T12:00:00.000Z");
    private static final String EVENT_ID = "00000000-0000-0000-0000-000000000010";

    @ParameterizedTest
    @CsvSource({"S, 0, 1, HEALTHY, 0,", "F, 1, 0, DEGRADED, 0, 0", "SF, 1, 0, DEGRADED, 1, 1", "FFFF, 4, 0, DEGRADED, 0, 0", "FFFFF, 5, 0, UNHEALTHY, 4, 0", "FFFFFF, 6, 0, UNHEALTHY, 4, 0", "FFFFFS, 0, 1, DEGRADED, 5,", "FFFFFSS, 0, 2, DEGRADED, 5,", "FFFFFSSS, 0, 3, HEALTHY, 7,"})
    void derivesCountersStateTransitionTimeAndRunStartFromTheSequence(String outcomes, int expectedFailures, int expectedSuccesses, EndpointHealthState expectedEndpointHealthState, int transitionMinute, @Nullable Integer failingSinceMinute) {
        List<EndpointHealthSignal> endpointHealthSignals = EndpointHealthFixtures.signals(outcomes);
        Instant expectedFailingSince = Objects.isNull(failingSinceMinute) ? null : EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plus(Duration.ofMinutes(failingSinceMinute));

        Assertions.assertThat(project(endpointHealthSignals)).isEqualTo(new EndpointHealth(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, outcomes.length(), expectedEndpointHealthState, EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plus(Duration.ofMinutes(transitionMinute)), EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plus(Duration.ofMinutes(outcomes.length() - 1L)), expectedFailingSince, expectedFailures, expectedSuccesses, endpointHealthSignals));
    }

    @Test
    void retainsASignalExactlyTwentyFourHoursOlderThanTheNewest() {
        EndpointHealthSignal boundaryEndpointHealthSignal = EndpointHealthFixtures.signal(1, Instant.parse("2026-01-01T12:00:00.000Z"), DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal newestEndpointHealthSignal = EndpointHealthFixtures.signal(2, NEWEST_ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED);

        for (List<EndpointHealthSignal> arrivals : List.of(List.of(boundaryEndpointHealthSignal, newestEndpointHealthSignal), List.of(newestEndpointHealthSignal, boundaryEndpointHealthSignal))) {
            EndpointHealth endpointHealth = project(arrivals);
            Assertions.assertThat(endpointHealth.signals()).containsExactly(boundaryEndpointHealthSignal, newestEndpointHealthSignal);
            Assertions.assertThat(endpointHealth.state()).isEqualTo(EndpointHealthState.DEGRADED);
        }
    }

    @Test
    void dropsASignalOneMillisecondOlderThanTheWindow() {
        EndpointHealthSignal expiredEndpointHealthSignal = EndpointHealthFixtures.signal(1, Instant.parse("2026-01-01T11:59:59.999Z"), DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal newestEndpointHealthSignal = EndpointHealthFixtures.signal(2, NEWEST_ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED);

        EndpointHealth endpointHealth = project(List.of(expiredEndpointHealthSignal, newestEndpointHealthSignal));

        Assertions.assertThat(endpointHealth.signals()).containsExactly(newestEndpointHealthSignal);
        Assertions.assertThat(endpointHealth.state()).isEqualTo(EndpointHealthState.HEALTHY);
        Assertions.assertThat(endpointHealth.consecutiveSuccesses()).isEqualTo(1);
        Assertions.assertThat(EndpointHealthPolicy.apply(project(List.of(newestEndpointHealthSignal)), EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, expiredEndpointHealthSignal)).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"F, 100, 0, 100, 0, UNHEALTHY", "F, 101, 1, 100, 0, UNHEALTHY", "S, 100, 0, 0, 100, HEALTHY", "S, 101, 1, 0, 100, HEALTHY"})
    void retainsTheNewestHundredSignalsAndCapsTheCounters(String outcome, int signalCount, int droppedCount, int expectedFailures, int expectedSuccesses, EndpointHealthState expectedEndpointHealthState) {
        List<EndpointHealthSignal> endpointHealthSignals = EndpointHealthFixtures.signals(outcome.repeat(signalCount));

        EndpointHealth endpointHealth = project(endpointHealthSignals);

        Assertions.assertThat(endpointHealth.signals()).hasSize(100).containsExactlyElementsOf(endpointHealthSignals.subList(droppedCount, signalCount));
        Assertions.assertThat(endpointHealth.consecutiveFailures()).isEqualTo(expectedFailures);
        Assertions.assertThat(endpointHealth.consecutiveSuccesses()).isEqualTo(expectedSuccesses);
        Assertions.assertThat(endpointHealth.state()).isEqualTo(expectedEndpointHealthState);
    }

    @Test
    void dropsALateSignalOlderThanTheNewestHundred() {
        EndpointHealth storedEndpointHealth = project(EndpointHealthFixtures.signals("S".repeat(100)));
        EndpointHealthSignal lateEndpointHealthSignal = EndpointHealthFixtures.signal(101, EndpointHealthFixtures.FIRST_ATTEMPTED_AT.minusMillis(1), DeliveryOutcome.RETRYABLE_FAILURE);

        Assertions.assertThat(EndpointHealthPolicy.apply(storedEndpointHealth, EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, lateEndpointHealthSignal)).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("tiedSignals")
    void breaksEqualTimesByEventTextThenReplayCountThenAttemptNumber(EndpointHealthSignal olderEndpointHealthSignal, EndpointHealthSignal newerEndpointHealthSignal) {
        Assertions.assertThat(project(List.of(olderEndpointHealthSignal, newerEndpointHealthSignal)).signals()).containsExactly(olderEndpointHealthSignal, newerEndpointHealthSignal);
        Assertions.assertThat(project(List.of(newerEndpointHealthSignal, olderEndpointHealthSignal)).signals()).containsExactly(olderEndpointHealthSignal, newerEndpointHealthSignal);
    }

    private static Stream<Arguments> tiedSignals() {
        // In the 7fffffff and 80000000 pair, UUID.compareTo treats the second ID as negative and orders it first.
        return Stream.of(Arguments.of(tiedSignal("00000000-0000-0000-0000-000000000001", 9, 9), tiedSignal("00000000-0000-0000-0000-000000000002", 0, 1)), Arguments.of(tiedSignal("7fffffff-ffff-ffff-ffff-ffffffffffff", 0, 1), tiedSignal("80000000-0000-0000-0000-000000000000", 0, 1)), Arguments.of(tiedSignal(EVENT_ID, 2, 9), tiedSignal(EVENT_ID, 10, 1)), Arguments.of(tiedSignal(EVENT_ID, -1, 9), tiedSignal(EVENT_ID, 0, 1)), Arguments.of(tiedSignal(EVENT_ID, 1, 2), tiedSignal(EVENT_ID, 1, 10)), Arguments.of(tiedSignal(EVENT_ID, 1, Integer.MIN_VALUE), tiedSignal(EVENT_ID, 1, Integer.MAX_VALUE)));
    }

    private static EndpointHealthSignal tiedSignal(String eventId, int replayCount, int attemptNumber) {
        return new EndpointHealthSignal(UUID.fromString(eventId), replayCount, attemptNumber, NEWEST_ATTEMPTED_AT, DeliveryOutcome.RETRYABLE_FAILURE, 503, "HTTP_FAILURE");
    }

    @Test
    void countsBothFailureOutcomesWithAndWithoutStatusAndType() {
        Instant firstAttemptedAt = EndpointHealthFixtures.FIRST_ATTEMPTED_AT;
        List<EndpointHealthSignal> endpointHealthSignals = List.of(new EndpointHealthSignal(new UUID(0L, 1L), 0, 1, firstAttemptedAt, DeliveryOutcome.RETRYABLE_FAILURE, 503, "HTTP_FAILURE"), new EndpointHealthSignal(new UUID(0L, 2L), 0, 1, firstAttemptedAt.plusSeconds(1), DeliveryOutcome.PERMANENT_FAILURE, 400, "HTTP_FAILURE"), new EndpointHealthSignal(new UUID(0L, 3L), 0, 1, firstAttemptedAt.plusSeconds(2), DeliveryOutcome.RETRYABLE_FAILURE, null, "TIMEOUT"), new EndpointHealthSignal(new UUID(0L, 4L), 0, 1, firstAttemptedAt.plusSeconds(3), DeliveryOutcome.RETRYABLE_FAILURE, null, null), new EndpointHealthSignal(new UUID(0L, 5L), 0, 1, firstAttemptedAt.plusSeconds(4), DeliveryOutcome.PERMANENT_FAILURE, null, null));

        EndpointHealth endpointHealth = project(endpointHealthSignals);

        Assertions.assertThat(endpointHealth.consecutiveFailures()).isEqualTo(5);
        Assertions.assertThat(endpointHealth.state()).isEqualTo(EndpointHealthState.UNHEALTHY);
        Assertions.assertThat(endpointHealth.signals()).containsExactlyElementsOf(endpointHealthSignals);
    }

    @Test
    void aLateFailureCanCompleteTheThresholdAtTheNewestSignalTime() {
        List<EndpointHealthSignal> earlierEndpointHealthSignals = Stream.of(0, 1, 3, 4).map(EndpointHealthPolicyTests::failureAtMinute).toList();
        EndpointHealth degradedEndpointHealth = project(earlierEndpointHealthSignals);
        Assertions.assertThat(degradedEndpointHealth.state()).isEqualTo(EndpointHealthState.DEGRADED);
        Assertions.assertThat(degradedEndpointHealth.transitionedAt()).isEqualTo(Instant.parse("2026-01-01T10:00:00Z"));

        EndpointHealth unhealthyEndpointHealth = EndpointHealthPolicy.apply(degradedEndpointHealth, EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, failureAtMinute(2)).orElseThrow();

        Assertions.assertThat(EndpointHealthPolicy.isConsistent(unhealthyEndpointHealth)).isTrue();
        Assertions.assertThat(unhealthyEndpointHealth.state()).isEqualTo(EndpointHealthState.UNHEALTHY);
        Assertions.assertThat(unhealthyEndpointHealth.transitionedAt()).isEqualTo(Instant.parse("2026-01-01T10:04:00Z"));
        Assertions.assertThat(unhealthyEndpointHealth.signals()).containsExactlyElementsOf(Stream.of(0, 1, 2, 3, 4).map(EndpointHealthPolicyTests::failureAtMinute).toList());
    }

    private static EndpointHealthSignal failureAtMinute(int minute) {
        return EndpointHealthFixtures.signal(minute + 1, Instant.parse("2026-01-01T10:00:00Z").plus(Duration.ofMinutes(minute)), DeliveryOutcome.RETRYABLE_FAILURE);
    }

    @Test
    void ignoresADuplicateIdentityWithADifferentResultAndTime() {
        EndpointHealth storedEndpointHealth = project(EndpointHealthFixtures.signals("FF"));
        EndpointHealthSignal duplicateEndpointHealthSignal = EndpointHealthFixtures.signal(1, NEWEST_ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED);

        Assertions.assertThat(EndpointHealthPolicy.apply(storedEndpointHealth, EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, duplicateEndpointHealthSignal)).isEmpty();
    }

    @Test
    void everyArrivalOrderGivesTheSameSignalsCountersAndState() {
        EndpointHealthSignal expiredEndpointHealthSignal = EndpointHealthFixtures.signal(1, NEWEST_ATTEMPTED_AT.minus(Duration.ofHours(24)).minusMillis(1), DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal boundaryEndpointHealthSignal = EndpointHealthFixtures.signal(2, NEWEST_ATTEMPTED_AT.minus(Duration.ofHours(24)), DeliveryOutcome.PERMANENT_FAILURE);
        EndpointHealthSignal middleEndpointHealthSignal = EndpointHealthFixtures.signal(3, NEWEST_ATTEMPTED_AT.minusSeconds(60), DeliveryOutcome.SUCCEEDED);
        EndpointHealthSignal tiedEndpointHealthSignal = EndpointHealthFixtures.signal(4, NEWEST_ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED);
        EndpointHealthSignal newestEndpointHealthSignal = EndpointHealthFixtures.signal(5, NEWEST_ATTEMPTED_AT, DeliveryOutcome.SUCCEEDED);
        List<List<EndpointHealthSignal>> arrivalOrders = permutations(List.of(expiredEndpointHealthSignal, boundaryEndpointHealthSignal, middleEndpointHealthSignal, tiedEndpointHealthSignal, newestEndpointHealthSignal));

        Assertions.assertThat(arrivalOrders).hasSize(120).allSatisfy(arrivalOrder -> {
            EndpointHealth endpointHealth = project(arrivalOrder);
            Assertions.assertThat(endpointHealth.signals()).containsExactly(boundaryEndpointHealthSignal, middleEndpointHealthSignal, tiedEndpointHealthSignal, newestEndpointHealthSignal);
            Assertions.assertThat(endpointHealth.consecutiveFailures()).isZero();
            Assertions.assertThat(endpointHealth.consecutiveSuccesses()).isEqualTo(3);
            Assertions.assertThat(endpointHealth.state()).isEqualTo(EndpointHealthState.HEALTHY);
        });
    }

    private static List<List<EndpointHealthSignal>> permutations(List<EndpointHealthSignal> endpointHealthSignals) {
        if (endpointHealthSignals.isEmpty()) {
            return List.of(List.of());
        }
        List<List<EndpointHealthSignal>> permutations = new ArrayList<>();
        for (int index = 0; index < endpointHealthSignals.size(); index++) {
            List<EndpointHealthSignal> remainingEndpointHealthSignals = new ArrayList<>(endpointHealthSignals);
            EndpointHealthSignal firstEndpointHealthSignal = remainingEndpointHealthSignals.remove(index);
            for (List<EndpointHealthSignal> remainingPermutation : permutations(remainingEndpointHealthSignals)) {
                List<EndpointHealthSignal> permutation = new ArrayList<>(List.of(firstEndpointHealthSignal));
                permutation.addAll(remainingPermutation);
                permutations.add(permutation);
            }
        }
        return permutations;
    }

    @ParameterizedTest
    // 0 minutes: equal times exercise the tie-break order and the limit.
    // 1 minute: all 130 signals are inside the window, so the limit applies.
    // 15 minutes: the signals span more than 32 hours. The window holds 97, including the one at its lower bound.
    @CsvSource({"0, 100", "1, 100", "15, 97"})
    void everyRecordBuiltFromShuffledArrivalsIsConsistent(int minutesBetweenSignals, int expectedSignalCount) {
        for (int seed = 0; seed < 20; seed++) {
            Random random = new Random(seed);
            List<EndpointHealthSignal> endpointHealthSignals = IntStream.range(0, 130).mapToObj(index -> EndpointHealthFixtures.signal(index + 1, NEWEST_ATTEMPTED_AT.plus(Duration.ofMinutes((long) index * minutesBetweenSignals)), DeliveryOutcome.values()[random.nextInt(DeliveryOutcome.values().length)])).toList();
            List<EndpointHealthSignal> arrivals = new ArrayList<>(endpointHealthSignals);
            Collections.shuffle(arrivals, random);

            Assertions.assertThat(project(arrivals).signals()).as("seed %d", seed).hasSize(expectedSignalCount);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("inconsistentRecords")
    void detectsARecordThatDisagreesWithItsSignals(String description, EndpointHealth endpointHealth) {
        Assertions.assertThat(EndpointHealthPolicy.isConsistent(endpointHealth)).isFalse();
    }

    // Each record breaks one rule. All its other values agree with its signals.
    private static Stream<Arguments> inconsistentRecords() {
        List<EndpointHealthSignal> recoveringSignals = EndpointHealthFixtures.signals("FFFFFS");
        Instant newestAttemptedAt = recoveringSignals.getLast().attemptedAt();
        EndpointHealthSignal firstFailure = recoveringSignals.getFirst();
        EndpointHealthSignal repeatedFailure = EndpointHealthFixtures.signal(1, firstFailure.attemptedAt().plusSeconds(1), DeliveryOutcome.RETRYABLE_FAILURE);
        EndpointHealthSignal expiredFailure = EndpointHealthFixtures.signal(9, firstFailure.attemptedAt().minus(Duration.ofHours(24)).minusMillis(1), DeliveryOutcome.RETRYABLE_FAILURE);
        return Stream.of(Arguments.of("negative counter", recordOf(EndpointHealthState.DEGRADED, newestAttemptedAt, newestAttemptedAt, -1, 1, recoveringSignals)), Arguments.of("both counters above zero", recordOf(EndpointHealthState.DEGRADED, newestAttemptedAt, newestAttemptedAt, 5, 1, recoveringSignals)), Arguments.of("wrong success counter", recordOf(EndpointHealthState.DEGRADED, newestAttemptedAt, newestAttemptedAt, 0, 2, recoveringSignals)), Arguments.of("wrong state", recordOf(EndpointHealthState.HEALTHY, newestAttemptedAt, newestAttemptedAt, 0, 1, recoveringSignals)), Arguments.of("newest time after the newest signal", recordOf(EndpointHealthState.DEGRADED, newestAttemptedAt, newestAttemptedAt.plusMillis(1), 0, 1, recoveringSignals)), Arguments.of("transition after the newest signal", recordOf(EndpointHealthState.DEGRADED, newestAttemptedAt.plusMillis(1), newestAttemptedAt, 0, 1, recoveringSignals)), Arguments.of("signals out of order", degradedRecord(List.of(recoveringSignals.get(1), firstFailure, recoveringSignals.get(2)))), Arguments.of("repeated identity", degradedRecord(List.of(firstFailure, repeatedFailure))), Arguments.of("signal outside the window", degradedRecord(List.of(expiredFailure, firstFailure))), Arguments.of("101 signals", unhealthyRecord(EndpointHealthFixtures.signals("F".repeat(101)))));
    }

    private static EndpointHealth degradedRecord(List<EndpointHealthSignal> failureSignals) {
        Instant newestAttemptedAt = failureSignals.getLast().attemptedAt();
        return recordOf(EndpointHealthState.DEGRADED, newestAttemptedAt, newestAttemptedAt, failureSignals.size(), 0, failureSignals);
    }

    private static EndpointHealth unhealthyRecord(List<EndpointHealthSignal> failureSignals) {
        Instant newestAttemptedAt = failureSignals.getLast().attemptedAt();
        return recordOf(EndpointHealthState.UNHEALTHY, newestAttemptedAt, newestAttemptedAt, 100, 0, failureSignals);
    }

    private static EndpointHealth recordOf(EndpointHealthState endpointHealthState, Instant transitionedAt, Instant newestAttemptedAt, int consecutiveFailures, int consecutiveSuccesses, List<EndpointHealthSignal> endpointHealthSignals) {
        return new EndpointHealth(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, 1L, endpointHealthState, transitionedAt, newestAttemptedAt, EndpointHealthFixtures.failingSince(endpointHealthSignals), consecutiveFailures, consecutiveSuccesses, endpointHealthSignals);
    }

    @Test
    void aLateRetainedSuccessMovesTheRunStartToTheNextFailure() {
        List<EndpointHealthSignal> hourlyEndpointHealthSignals = IntStream.rangeClosed(0, 8).mapToObj(hour -> failureAt(hour + 1, "2026-01-01T12:00:00Z", Duration.ofHours(hour))).toList();
        EndpointHealth storedEndpointHealth = project(hourlyEndpointHealthSignals);
        Assertions.assertThat(storedEndpointHealth.failingSince()).isEqualTo(Instant.parse("2026-01-01T12:00:00Z"));

        EndpointHealth updatedEndpointHealth = applyConsistently(storedEndpointHealth, EndpointHealthFixtures.signal(10, Instant.parse("2026-01-01T15:30:00Z"), DeliveryOutcome.SUCCEEDED));

        Assertions.assertThat(updatedEndpointHealth.failingSince()).isEqualTo(Instant.parse("2026-01-01T16:00:00Z"));
    }

    @Test
    void aLateRetainedFailureMovesTheRunStartEarlier() {
        EndpointHealth storedEndpointHealth = project(List.of(failureAtMinute(5), failureAtMinute(6)));

        EndpointHealth updatedEndpointHealth = applyConsistently(storedEndpointHealth, failureAtMinute(2));

        Assertions.assertThat(updatedEndpointHealth.failingSince()).isEqualTo(Instant.parse("2026-01-01T10:02:00Z"));
    }

    @Test
    void trimmingByCountKeepsTheRunStart() {
        List<EndpointHealthSignal> endpointHealthSignals = IntStream.rangeClosed(0, 1440).mapToObj(minute -> failureAt(minute + 1, "2026-01-01T12:00:00Z", Duration.ofMinutes(minute))).toList();

        EndpointHealth endpointHealth = project(endpointHealthSignals);

        Assertions.assertThat(endpointHealth.signals()).hasSize(100).first().extracting(EndpointHealthSignal::attemptedAt).isEqualTo(Instant.parse("2026-01-02T10:21:00Z"));
        Assertions.assertThat(endpointHealth.failingSince()).isEqualTo(Instant.parse("2026-01-01T12:00:00Z"));
        // The late failure is older than the retained signals but newer than the start of the run.
        Assertions.assertThat(EndpointHealthPolicy.apply(endpointHealth, EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, failureAt(2000, "2026-01-02T10:20:30Z", Duration.ZERO))).isEmpty();
    }

    @Test
    void trimmingByAgeKeepsTheRunStart() {
        EndpointHealth endpointHealth = project(List.of(failureAt(1, "2026-01-01T12:00:00Z", Duration.ZERO), failureAt(2, "2026-01-02T00:00:00Z", Duration.ZERO), failureAt(3, "2026-01-02T18:00:00Z", Duration.ZERO)));

        Assertions.assertThat(endpointHealth.signals()).extracting(EndpointHealthSignal::attemptedAt).containsExactly(Instant.parse("2026-01-02T00:00:00Z"), Instant.parse("2026-01-02T18:00:00Z"));
        Assertions.assertThat(endpointHealth.failingSince()).isEqualTo(Instant.parse("2026-01-01T12:00:00Z"));
    }

    @ParameterizedTest
    @CsvSource({"2026-01-02T12:00:00Z, 2026-01-01T12:00:00Z", "2026-01-02T12:00:00.001Z, 2026-01-02T12:00:00.001Z"})
    void startsANewRunOnlyWhenNoEarlierSignalStaysRetained(Instant nextAttemptedAt, Instant expectedFailingSince) {
        EndpointHealth storedEndpointHealth = project(List.of(failureAt(1, "2026-01-01T12:00:00Z", Duration.ZERO)));

        EndpointHealth updatedEndpointHealth = applyConsistently(storedEndpointHealth, EndpointHealthFixtures.signal(2, nextAttemptedAt, DeliveryOutcome.RETRYABLE_FAILURE));

        Assertions.assertThat(updatedEndpointHealth.failingSince()).isEqualTo(expectedFailingSince);
    }

    // Each run start disagrees with the signals. All other values agree with them.
    @ParameterizedTest
    @CsvSource({"FFS, 2026-01-01T12:00:00Z", "FF,", "FSFF,", "FSFF, 2026-01-01T12:00:00Z", "FSFF, 2026-01-01T12:03:00Z", "FF, 2026-01-01T12:00:00.001Z"})
    void detectsARunStartThatDisagreesWithTheSignals(String outcomes, @Nullable Instant failingSince) {
        EndpointHealth endpointHealth = project(EndpointHealthFixtures.signals(outcomes));

        Assertions.assertThat(EndpointHealthPolicy.isConsistent(withFailingSince(endpointHealth, failingSince))).isFalse();
    }

    private static EndpointHealthSignal failureAt(int eventNumber, String firstAttemptedAt, Duration elapsedDuration) {
        return EndpointHealthFixtures.signal(eventNumber, Instant.parse(firstAttemptedAt).plus(elapsedDuration), DeliveryOutcome.RETRYABLE_FAILURE);
    }

    private static EndpointHealth withFailingSince(EndpointHealth endpointHealth, @Nullable Instant failingSince) {
        return new EndpointHealth(endpointHealth.endpointHealthKey(), endpointHealth.revision(), endpointHealth.state(), endpointHealth.transitionedAt(), endpointHealth.newestAttemptedAt(), failingSince, endpointHealth.consecutiveFailures(), endpointHealth.consecutiveSuccesses(), endpointHealth.signals());
    }

    private static EndpointHealth applyConsistently(EndpointHealth storedEndpointHealth, EndpointHealthSignal endpointHealthSignal) {
        EndpointHealth updatedEndpointHealth = EndpointHealthPolicy.apply(storedEndpointHealth, EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, endpointHealthSignal).orElseThrow();
        Assertions.assertThat(EndpointHealthPolicy.isConsistent(updatedEndpointHealth)).isTrue();
        return updatedEndpointHealth;
    }

    // Checks every intermediate record, because a false rejection would block a partition.
    private static EndpointHealth project(List<EndpointHealthSignal> endpointHealthSignals) {
        EndpointHealth endpointHealth = null;
        for (EndpointHealthSignal endpointHealthSignal : endpointHealthSignals) {
            endpointHealth = EndpointHealthPolicy.apply(endpointHealth, EndpointHealthFixtures.ENDPOINT_HEALTH_KEY, endpointHealthSignal).orElse(endpointHealth);
            Assertions.assertThat(EndpointHealthPolicy.isConsistent(endpointHealth)).as("%s", endpointHealth).isTrue();
        }
        return endpointHealth;
    }
}
