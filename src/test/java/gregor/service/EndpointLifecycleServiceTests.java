package gregor.service;

import gregor.component.EndpointLifecycleTransitionRecorder;
import gregor.component.MeterRegistryFixtures;
import gregor.config.properties.LifecycleProperties;
import gregor.dto.EndpointHealthResponse;
import gregor.dto.EndpointLifecycleAction;
import gregor.dto.EndpointLifecycleCommandRequest;
import gregor.dto.EndpointLifecycleInspectionResponse;
import gregor.dto.EndpointLifecycleResponse;
import gregor.dto.RecentFailuresStatus;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthState;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import gregor.exception.EndpointHealthQueryException;
import gregor.exception.EndpointLifecycleException;
import gregor.exception.EndpointLifecycleException.Reason;
import gregor.repository.EndpointLifecycleRepository;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

class EndpointLifecycleServiceTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final EndpointLifecycleTransition DISABLED_ENDPOINT_LIFECYCLE_TRANSITION = EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED);
    private static final IllegalStateException ILLEGAL_STATE_EXCEPTION = new IllegalStateException("Endpoint lifecycle read failed");

    private final EndpointLifecycleRepository endpointLifecycleRepository = Mockito.mock(EndpointLifecycleRepository.class);
    private final EndpointHealthQueryService endpointHealthQueryService = Mockito.mock(EndpointHealthQueryService.class);
    private final EndpointLifecycleTransitionRecorder endpointLifecycleTransitionRecorder = Mockito.mock(EndpointLifecycleTransitionRecorder.class);
    private final Clock clock = Mockito.mock(Clock.class);

    @BeforeEach
    void advanceTheClockForEachReading() {
        Mockito.when(this.clock.instant()).thenReturn(Instant.parse("2026-01-01T12:00:00.123456789Z"), Instant.parse("2026-01-01T12:00:01Z"));
    }

    @AfterEach
    void clearInterruption() {
        Thread.interrupted();
    }

    @Test
    void storesTheFirstTransitionAtRevisionOneWithAMillisecondTimestamp() {
        this.returnLatest(null);
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenReturn(true);

        EndpointLifecycleResponse endpointLifecycleResponse = this.apply(EndpointLifecycleAction.DISABLE, 0L);

        EndpointLifecycleTransition endpointLifecycleTransition = this.captureWrites(1).getFirst();
        Assertions.assertThat(endpointLifecycleTransition.transitionId()).isNotNull();
        Assertions.assertThat(endpointLifecycleTransition).isEqualTo(new EndpointLifecycleTransition(ENDPOINT_HEALTH_KEY, 1L, endpointLifecycleTransition.transitionId(), EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED, "bob", EndpointLifecycleActorType.OPERATOR, "Operator request", Instant.parse("2026-01-01T12:00:00.123Z")));
        assertResponse(endpointLifecycleResponse, endpointLifecycleTransition);
        this.verifyRecorded(endpointLifecycleTransition);
        this.verifyReads(1);
        Mockito.verifyNoInteractions(this.endpointHealthQueryService);
    }

    @Test
    void storesTheNextTransitionAtTheNextRevision() {
        this.returnLatest(EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, EndpointLifecycleState.AUTOMATICALLY_DISABLED));
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenReturn(true);

        EndpointLifecycleResponse endpointLifecycleResponse = this.apply(EndpointLifecycleAction.RE_ENABLE, 1L);

        EndpointLifecycleTransition endpointLifecycleTransition = this.captureWrites(1).getFirst();
        Assertions.assertThat(endpointLifecycleTransition.revision()).isEqualTo(2L);
        Assertions.assertThat(endpointLifecycleTransition.fromState()).isEqualTo(EndpointLifecycleState.AUTOMATICALLY_DISABLED);
        Assertions.assertThat(endpointLifecycleTransition.toState()).isEqualTo(EndpointLifecycleState.RECOVERING);
        assertResponse(endpointLifecycleResponse, endpointLifecycleTransition);
        this.verifyRecorded(endpointLifecycleTransition);
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, Long.MAX_VALUE})
    void returnsTheStoredTransitionForAnUnchangedCommandWithoutAWrite(long revision) {
        EndpointLifecycleTransition endpointLifecycleTransition = EndpointLifecycleTransitionFixtures.transition(revision, EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED);
        this.returnLatest(endpointLifecycleTransition);

        assertResponse(this.apply(EndpointLifecycleAction.DISABLE, revision), endpointLifecycleTransition);

        this.verifyNothingChanged(1);
    }

    @Test
    void returnsRevisionZeroForAnUnchangedCommandWithoutARecord() {
        this.returnLatest(null);

        Assertions.assertThat(this.apply(EndpointLifecycleAction.RE_ENABLE, 0L)).isEqualTo(new EndpointLifecycleResponse(ENDPOINT_HEALTH_KEY.tenantId(), ENDPOINT_HEALTH_KEY.endpointId(), EndpointLifecycleState.ENABLED, 0L, null));

        this.verifyNothingChanged(1);
    }

    @ParameterizedTest
    @CsvSource({"DISABLE, 0", "DISABLE, 2", "RE_ENABLE, 0", "RE_ENABLE, 2"})
    void rejectsAnotherRevisionEvenWhenTheStateAlreadyMatches(EndpointLifecycleAction endpointLifecycleAction, long expectedRevision) {
        this.returnLatest(DISABLED_ENDPOINT_LIFECYCLE_TRANSITION);

        assertFailure(() -> this.apply(endpointLifecycleAction, expectedRevision), Reason.REVISION_CONFLICT);

        this.verifyNothingChanged(1);
    }

    @Test
    void rejectsAPositiveRevisionWithoutARecord() {
        this.returnLatest(null);

        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 1L), Reason.REVISION_CONFLICT);

        this.verifyNothingChanged(1);
    }

    @Test
    void repeatsAnUnappliedWriteWithTheSameTransition() {
        this.returnLatest(null);
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenReturn(false, true);

        EndpointLifecycleResponse endpointLifecycleResponse = this.apply(EndpointLifecycleAction.DISABLE, 0L);

        List<EndpointLifecycleTransition> endpointLifecycleTransitions = this.captureWrites(2);
        Assertions.assertThat(endpointLifecycleTransitions.getLast()).isEqualTo(endpointLifecycleTransitions.getFirst());
        assertResponse(endpointLifecycleResponse, endpointLifecycleTransitions.getFirst());
        this.verifyRecorded(endpointLifecycleTransitions.getFirst());
        this.verifyReads(2);
    }

    @Test
    void confirmsItsOwnLatestTransitionAfterALostResult() {
        AtomicReference<EndpointLifecycleTransition> appliedEndpointLifecycleTransitionAtomicReference = this.loseTheResultOfAnAppliedWrite();
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> Optional.ofNullable(appliedEndpointLifecycleTransitionAtomicReference.get()));

        EndpointLifecycleResponse endpointLifecycleResponse = this.apply(EndpointLifecycleAction.DISABLE, 0L);

        EndpointLifecycleTransition endpointLifecycleTransition = this.captureWrites(1).getFirst();
        assertResponse(endpointLifecycleResponse, endpointLifecycleTransition);
        this.verifyRecorded(endpointLifecycleTransition);
        this.verifyReads(2);
    }

    @Test
    void confirmsItsOwnSupersededTransitionWithTheStateThatItProduced() {
        AtomicReference<EndpointLifecycleTransition> appliedEndpointLifecycleTransitionAtomicReference = this.loseTheResultOfAnAppliedWrite();
        this.returnLatest(null, EndpointLifecycleTransitionFixtures.transition(2L, EndpointLifecycleState.MANUALLY_DISABLED, EndpointLifecycleState.ENABLED));
        Mockito.when(this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L)).thenAnswer(_ -> Optional.of(appliedEndpointLifecycleTransitionAtomicReference.get()));

        EndpointLifecycleResponse endpointLifecycleResponse = this.apply(EndpointLifecycleAction.DISABLE, 0L);

        EndpointLifecycleTransition endpointLifecycleTransition = this.captureWrites(1).getFirst();
        assertResponse(endpointLifecycleResponse, endpointLifecycleTransition);
        Assertions.assertThat(endpointLifecycleResponse.revision()).isEqualTo(1L);
        this.verifyRecorded(endpointLifecycleTransition);
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 3L})
    void rejectsACommandThatAnotherTransitionOvertook(long latestRevision) {
        this.returnLatest(null, EndpointLifecycleTransitionFixtures.transition(latestRevision, EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED));
        Mockito.when(this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L)).thenReturn(Optional.of(DISABLED_ENDPOINT_LIFECYCLE_TRANSITION));

        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.REVISION_CONFLICT);

        this.captureWrites(1);
        this.verifyNothingRecorded();
    }

    @Test
    void leavesASupersededCommandUnconfirmedWhenItsRevisionIsAbsentOrUnreadable() {
        this.returnLatest(null, EndpointLifecycleTransitionFixtures.transition(2L, EndpointLifecycleState.MANUALLY_DISABLED, EndpointLifecycleState.ENABLED));
        Mockito.when(this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L)).thenReturn(Optional.empty());
        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.UNAVAILABLE);

        this.returnLatest(null, EndpointLifecycleTransitionFixtures.transition(2L, EndpointLifecycleState.MANUALLY_DISABLED, EndpointLifecycleState.ENABLED));
        Mockito.when(this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L)).thenThrow(ILLEGAL_STATE_EXCEPTION);
        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.UNAVAILABLE);

        this.verifyNothingRecorded();
    }

    @Test
    void endsWithoutAWriteWhenTheFirstReadFails() {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenThrow(ILLEGAL_STATE_EXCEPTION);

        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.UNAVAILABLE);

        this.verifyNothingChanged(1);
    }

    @Test
    void endsWithoutAnotherCycleWhenTheReadAfterAnUnknownWriteFails() {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty()).thenThrow(ILLEGAL_STATE_EXCEPTION);

        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.UNAVAILABLE);

        this.verifyReads(2);
        this.captureWrites(1);
        this.verifyNothingRecorded();
    }

    @Test
    void leavesTheCommandUnconfirmedAfterTenCycles() {
        this.returnLatest(null);

        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.UNAVAILABLE);

        this.verifyReads(10);
        this.captureWrites(10);
        this.verifyNothingRecorded();
    }

    @Test
    void confirmsACommandInTheTenthCycle() {
        this.returnLatest(null);
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenReturn(false, false, false, false, false, false, false, false, false, true);

        EndpointLifecycleResponse endpointLifecycleResponse = this.apply(EndpointLifecycleAction.DISABLE, 0L);

        EndpointLifecycleTransition endpointLifecycleTransition = this.captureWrites(10).getLast();
        assertResponse(endpointLifecycleResponse, endpointLifecycleTransition);
        this.verifyRecorded(endpointLifecycleTransition);
    }

    @Test
    void refusesAStateChangeAtTheMaximumRevision() {
        this.returnLatest(EndpointLifecycleTransitionFixtures.transition(Long.MAX_VALUE, EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED));

        assertFailure(() -> this.apply(EndpointLifecycleAction.RE_ENABLE, Long.MAX_VALUE), Reason.UNAVAILABLE);

        this.verifyNothingChanged(1);
    }

    @Test
    void startsNoCycleWhenAlreadyInterrupted() {
        Thread.currentThread().interrupt();

        assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.UNAVAILABLE);

        Assertions.assertThat(Thread.interrupted()).isTrue();
        this.verifyNothingChanged(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void keepsTheInterruptionAndReturnsOnlyAConfirmedResult(boolean applied) {
        this.returnLatest(null);
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            return applied;
        });

        if (applied) {
            EndpointLifecycleResponse endpointLifecycleResponse = this.apply(EndpointLifecycleAction.DISABLE, 0L);
            Assertions.assertThat(endpointLifecycleResponse.state()).isEqualTo(EndpointLifecycleState.MANUALLY_DISABLED);
        } else {
            assertFailure(() -> this.apply(EndpointLifecycleAction.DISABLE, 0L), Reason.UNAVAILABLE);
        }

        Assertions.assertThat(Thread.interrupted()).isTrue();
        this.verifyReads(1);
        this.captureWrites(1);
        Mockito.verify(this.endpointLifecycleTransitionRecorder, Mockito.times(applied ? 1 : 0)).recordTransition(Mockito.any());
    }

    @Test
    void rejectsCommandsBeforeStorageAccessWhenWritesAreDisabled() {
        EndpointLifecycleService endpointLifecycleService = this.service(false, this.endpointLifecycleTransitionRecorder);

        assertFailure(() -> endpointLifecycleService.apply(ENDPOINT_HEALTH_KEY, EndpointLifecycleAction.DISABLE, request(0L)), Reason.WRITES_DISABLED);

        this.verifyNothingChanged(0);
    }

    @Test
    void returnsAConfirmedResultWhenTheMetricFails() {
        this.returnLatest(null);
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenReturn(true);
        EndpointLifecycleService endpointLifecycleService = this.service(true, new EndpointLifecycleTransitionRecorder(MeterRegistryFixtures.failing()));

        EndpointLifecycleResponse endpointLifecycleResponse = endpointLifecycleService.apply(ENDPOINT_HEALTH_KEY, EndpointLifecycleAction.DISABLE, request(0L));

        assertResponse(endpointLifecycleResponse, this.captureWrites(1).getFirst());
    }

    @Test
    void inspectsLifecycleStateWithRecentFailures() {
        this.returnLatest(DISABLED_ENDPOINT_LIFECYCLE_TRANSITION);
        EndpointHealthResponse endpointHealthResponse = EndpointHealthResponse.from(EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 2L, EndpointHealthState.DEGRADED, EndpointHealthFixtures.FIRST_ATTEMPTED_AT.plusSeconds(60), 1, 0, EndpointHealthFixtures.signals("SF")));
        Mockito.when(this.endpointHealthQueryService.find(ENDPOINT_HEALTH_KEY)).thenReturn(endpointHealthResponse);

        EndpointLifecycleInspectionResponse endpointLifecycleInspectionResponse = this.service(false, this.endpointLifecycleTransitionRecorder).inspect(ENDPOINT_HEALTH_KEY);

        Assertions.assertThat(endpointLifecycleInspectionResponse.recentFailuresStatus()).isEqualTo(RecentFailuresStatus.AVAILABLE);
        Assertions.assertThat(endpointLifecycleInspectionResponse.recentFailures()).singleElement().satisfies(endpointHealthFailureResponse -> Assertions.assertThat(endpointHealthFailureResponse.eventId()).isEqualTo(new UUID(0L, 2L)));
        assertDisabled(endpointLifecycleInspectionResponse);
        this.verifyNothingChanged(1);
    }

    @ParameterizedTest
    @CsvSource({"NOT_FOUND, NO_RECORD", "UNAVAILABLE, UNAVAILABLE"})
    void keepsLifecycleFieldsWithoutReadableHealth(EndpointHealthQueryException.Reason reason, RecentFailuresStatus expectedRecentFailuresStatus) {
        this.returnLatest(DISABLED_ENDPOINT_LIFECYCLE_TRANSITION);
        Mockito.when(this.endpointHealthQueryService.find(ENDPOINT_HEALTH_KEY)).thenThrow(new EndpointHealthQueryException(reason));

        EndpointLifecycleInspectionResponse endpointLifecycleInspectionResponse = this.service(true, this.endpointLifecycleTransitionRecorder).inspect(ENDPOINT_HEALTH_KEY);

        Assertions.assertThat(endpointLifecycleInspectionResponse.recentFailuresStatus()).isEqualTo(expectedRecentFailuresStatus);
        Assertions.assertThat(endpointLifecycleInspectionResponse.recentFailures()).isEmpty();
        assertDisabled(endpointLifecycleInspectionResponse);
    }

    @Test
    void failsInspectionWithoutAHealthReadWhenLifecycleStateIsUnreadable() {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenThrow(ILLEGAL_STATE_EXCEPTION);

        assertFailure(() -> this.service(true, this.endpointLifecycleTransitionRecorder).inspect(ENDPOINT_HEALTH_KEY), Reason.UNAVAILABLE);

        Mockito.verifyNoInteractions(this.endpointHealthQueryService);
    }

    private EndpointLifecycleResponse apply(EndpointLifecycleAction endpointLifecycleAction, long expectedRevision) {
        return this.service(true, this.endpointLifecycleTransitionRecorder).apply(ENDPOINT_HEALTH_KEY, endpointLifecycleAction, request(expectedRevision));
    }

    private EndpointLifecycleService service(boolean writesEnabled, EndpointLifecycleTransitionRecorder endpointLifecycleTransitionRecorder) {
        return new EndpointLifecycleService(this.endpointLifecycleRepository, this.endpointHealthQueryService, endpointLifecycleTransitionRecorder, new LifecycleProperties(writesEnabled), this.clock);
    }

    private static EndpointLifecycleCommandRequest request(long expectedRevision) {
        return new EndpointLifecycleCommandRequest(expectedRevision, "bob", "Operator request");
    }

    private void returnLatest(@Nullable EndpointLifecycleTransition endpointLifecycleTransition) {
        this.returnLatest(endpointLifecycleTransition, endpointLifecycleTransition);
    }

    // A null transition means that the endpoint has no record.
    private void returnLatest(@Nullable EndpointLifecycleTransition firstEndpointLifecycleTransition, @Nullable EndpointLifecycleTransition laterEndpointLifecycleTransition) {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.ofNullable(firstEndpointLifecycleTransition), Optional.ofNullable(laterEndpointLifecycleTransition));
    }

    private AtomicReference<EndpointLifecycleTransition> loseTheResultOfAnAppliedWrite() {
        AtomicReference<EndpointLifecycleTransition> appliedEndpointLifecycleTransitionAtomicReference = new AtomicReference<>();
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenAnswer(invocationOnMock -> {
            appliedEndpointLifecycleTransitionAtomicReference.set(invocationOnMock.getArgument(0));
            return false;
        });
        return appliedEndpointLifecycleTransitionAtomicReference;
    }

    private List<EndpointLifecycleTransition> captureWrites(int writes) {
        ArgumentCaptor<EndpointLifecycleTransition> argumentCaptor = ArgumentCaptor.forClass(EndpointLifecycleTransition.class);
        Mockito.verify(this.endpointLifecycleRepository, Mockito.times(writes)).insertIfAbsent(argumentCaptor.capture());
        return argumentCaptor.getAllValues();
    }

    private void verifyReads(int reads) {
        Mockito.verify(this.endpointLifecycleRepository, Mockito.times(reads)).findLatest(ENDPOINT_HEALTH_KEY);
    }

    private void verifyRecorded(EndpointLifecycleTransition endpointLifecycleTransition) {
        Mockito.verify(this.endpointLifecycleTransitionRecorder).recordTransition(endpointLifecycleTransition);
        Mockito.verifyNoMoreInteractions(this.endpointLifecycleTransitionRecorder);
    }

    private void verifyNothingRecorded() {
        Mockito.verifyNoInteractions(this.endpointLifecycleTransitionRecorder);
    }

    private void verifyNothingChanged(int reads) {
        this.verifyReads(reads);
        Mockito.verifyNoMoreInteractions(this.endpointLifecycleRepository);
        this.verifyNothingRecorded();
    }

    private static void assertFailure(ThrowingCallable throwingCallable, Reason reason) {
        Assertions.assertThatThrownBy(throwingCallable).isInstanceOfSatisfying(EndpointLifecycleException.class, endpointLifecycleException -> Assertions.assertThat(endpointLifecycleException.getReason()).isEqualTo(reason));
    }

    private static void assertResponse(EndpointLifecycleResponse endpointLifecycleResponse, EndpointLifecycleTransition endpointLifecycleTransition) {
        Assertions.assertThat(endpointLifecycleResponse.tenantId()).isEqualTo(ENDPOINT_HEALTH_KEY.tenantId());
        Assertions.assertThat(endpointLifecycleResponse.endpointId()).isEqualTo(ENDPOINT_HEALTH_KEY.endpointId());
        Assertions.assertThat(endpointLifecycleResponse.state()).isEqualTo(endpointLifecycleTransition.toState());
        Assertions.assertThat(endpointLifecycleResponse.revision()).isEqualTo(endpointLifecycleTransition.revision());
        Assertions.assertThat(endpointLifecycleResponse.latestTransition()).isNotNull().satisfies(endpointLifecycleTransitionResponse -> {
            Assertions.assertThat(endpointLifecycleTransitionResponse.transitionId()).isEqualTo(endpointLifecycleTransition.transitionId());
            Assertions.assertThat(endpointLifecycleTransitionResponse.fromState()).isEqualTo(endpointLifecycleTransition.fromState());
            Assertions.assertThat(endpointLifecycleTransitionResponse.actor()).isEqualTo(endpointLifecycleTransition.actor());
            Assertions.assertThat(endpointLifecycleTransitionResponse.actorType()).isEqualTo(endpointLifecycleTransition.actorType());
            Assertions.assertThat(endpointLifecycleTransitionResponse.reason()).isEqualTo(endpointLifecycleTransition.reason());
            Assertions.assertThat(endpointLifecycleTransitionResponse.transitionedAt()).isEqualTo(endpointLifecycleTransition.transitionedAt());
        });
    }

    private static void assertDisabled(EndpointLifecycleInspectionResponse endpointLifecycleInspectionResponse) {
        Assertions.assertThat(endpointLifecycleInspectionResponse.state()).isEqualTo(EndpointLifecycleState.MANUALLY_DISABLED);
        Assertions.assertThat(endpointLifecycleInspectionResponse.revision()).isEqualTo(1L);
        Assertions.assertThat(endpointLifecycleInspectionResponse.latestTransition()).isNotNull().satisfies(endpointLifecycleTransitionResponse -> Assertions.assertThat(endpointLifecycleTransitionResponse.transitionId()).isEqualTo(EndpointLifecycleTransitionFixtures.TRANSITION_ID));
    }
}
