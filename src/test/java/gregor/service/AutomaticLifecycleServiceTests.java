package gregor.service;

import gregor.component.EndpointLifecycleTransitionRecorder;
import gregor.config.AutomaticDisablementPropertiesFixtures;
import gregor.config.CircuitBreakerPropertiesFixtures;
import gregor.config.properties.AutomaticDisablementProperties;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleActorType;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransition;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import gregor.repository.EndpointHealthRepository;
import gregor.repository.EndpointLifecycleRepository;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

class AutomaticLifecycleServiceTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final UUID OTHER_TRANSITION_ID = UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb");
    // The first failure is at the time of the fixture transitions, so a stored transition excludes it from the count.
    private static final EndpointHealth FAILING_ENDPOINT_HEALTH = AutomaticLifecycleFixtures.project(AutomaticLifecycleFixtures.failures(21, Instant.parse("2026-01-01T12:00:00Z"), Instant.parse("2026-01-02T12:00:00Z")));

    private final EndpointLifecycleRepository endpointLifecycleRepository = Mockito.mock(EndpointLifecycleRepository.class);
    private final EndpointHealthRepository endpointHealthRepository = Mockito.mock(EndpointHealthRepository.class);
    private final EndpointLifecycleTransitionRecorder endpointLifecycleTransitionRecorder = Mockito.mock(EndpointLifecycleTransitionRecorder.class);
    private final Clock clock = Mockito.mock(Clock.class);
    private final List<EndpointLifecycleTransition> writtenEndpointLifecycleTransitions = new ArrayList<>();

    @BeforeEach
    void returnFailingHealthAndAdvanceTheClockForEachReading() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(FAILING_ENDPOINT_HEALTH));
        Mockito.when(this.clock.instant()).thenReturn(Instant.parse("2026-01-02T12:00:05.123456789Z"), Instant.parse("2026-01-02T12:00:06.987654321Z"));
    }

    @AfterEach
    void clearInterruption() {
        Thread.interrupted();
    }

    @Test
    void doesNothingWhenTheFeatureIsOff() {
        this.evaluate(AutomaticDisablementPropertiesFixtures.disabled());

        Mockito.verifyNoInteractions(this.endpointLifecycleRepository, this.endpointHealthRepository, this.endpointLifecycleTransitionRecorder);
    }

    @Test
    void readsLifecycleBeforeHealthThenStoresAndRecordsTheTransition() {
        this.returnWriteResults(true);

        this.evaluate();

        EndpointLifecycleTransition endpointLifecycleTransition = this.writtenEndpointLifecycleTransitions.getFirst();
        Assertions.assertThat(endpointLifecycleTransition.transitionId()).isNotNull();
        Assertions.assertThat(endpointLifecycleTransition).isEqualTo(automaticDisablement(1L, endpointLifecycleTransition.transitionId(), 21, "2026-01-02T12:00:05.123Z"));
        InOrder inOrder = Mockito.inOrder(this.endpointLifecycleRepository, this.endpointHealthRepository, this.endpointLifecycleTransitionRecorder);
        inOrder.verify(this.endpointLifecycleRepository).findLatest(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointHealthRepository).findByKey(ENDPOINT_HEALTH_KEY);
        inOrder.verify(this.endpointLifecycleRepository).insertIfAbsent(endpointLifecycleTransition);
        inOrder.verify(this.endpointLifecycleTransitionRecorder).recordTransition(endpointLifecycleTransition);
        inOrder.verifyNoMoreInteractions();
    }

    @Test
    void storesAConfirmedRecoveryAtTheNextRevision() {
        this.returnWriteResults(true);
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(stored(2L, EndpointLifecycleState.RECOVERING)));
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(AutomaticLifecycleFixtures.project(EndpointHealthFixtures.signals("SSS", Instant.parse("2026-01-02T12:00:00Z")))));

        this.evaluate();

        EndpointLifecycleTransition endpointLifecycleTransition = this.writtenEndpointLifecycleTransitions.getFirst();
        Assertions.assertThat(endpointLifecycleTransition).isEqualTo(new EndpointLifecycleTransition(ENDPOINT_HEALTH_KEY, 3L, endpointLifecycleTransition.transitionId(), EndpointLifecycleState.RECOVERING, EndpointLifecycleState.ENABLED, "gregor", EndpointLifecycleActorType.SYSTEM, "Recovery confirmed: 3 consecutive successes", Instant.parse("2026-01-02T12:00:05.123Z")));
        this.assertWritesAndRecords(1, endpointLifecycleTransition);
    }

    @Test
    void writesNothingWhenNoTransitionIsNeeded() {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(stored(1L, EndpointLifecycleState.AUTOMATICALLY_DISABLED)));

        this.evaluate();

        this.assertWritesAndRecords(0);
    }

    @Test
    void decidesAgainWithTheSameTransitionIdWhenTheAttemptedRevisionIsNotStored() {
        this.returnWriteResults(false, true);

        this.evaluate();

        UUID transitionId = this.writtenEndpointLifecycleTransitions.getFirst().transitionId();
        EndpointLifecycleTransition retriedEndpointLifecycleTransition = automaticDisablement(1L, transitionId, 21, "2026-01-02T12:00:06.987Z");
        Assertions.assertThat(this.writtenEndpointLifecycleTransitions).containsExactly(automaticDisablement(1L, transitionId, 21, "2026-01-02T12:00:05.123Z"), retriedEndpointLifecycleTransition);
        this.assertWritesAndRecords(2, retriedEndpointLifecycleTransition);
    }

    @Test
    void recordsAnUnknownWriteOnceWhenItsTransitionIsTheLatest() {
        this.returnWriteResults(false);
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenAnswer(_ -> this.writtenEndpointLifecycleTransitions.stream().findFirst());

        this.evaluate();

        this.assertWritesAndRecords(1, this.writtenEndpointLifecycleTransitions.getFirst());
    }

    @ParameterizedTest
    @EnumSource(value = EndpointLifecycleState.class, names = {"MANUALLY_DISABLED", "AUTOMATICALLY_DISABLED"})
    void stopsWithoutRecordingWhenAnotherWriterDisabledTheEndpointFirst(EndpointLifecycleState endpointLifecycleState) {
        this.returnWriteResults(false);
        this.returnLatestAfterTheFirstRead(stored(1L, endpointLifecycleState));

        this.evaluate();

        this.assertWritesAndRecords(1);
    }

    @Test
    void rebuildsTheTransitionFromTheStateOfAnotherWriter() {
        this.returnWriteResults(false, true);
        this.returnLatestAfterTheFirstRead(stored(1L, EndpointLifecycleState.RECOVERING));

        this.evaluate();

        UUID transitionId = this.writtenEndpointLifecycleTransitions.getFirst().transitionId();
        String reason = "Sustained failure: 20 consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z.";
        EndpointLifecycleTransition rebuiltEndpointLifecycleTransition = new EndpointLifecycleTransition(ENDPOINT_HEALTH_KEY, 2L, transitionId, EndpointLifecycleState.RECOVERING, EndpointLifecycleState.AUTOMATICALLY_DISABLED, "gregor", EndpointLifecycleActorType.SYSTEM, reason, Instant.parse("2026-01-02T12:00:06.987Z"));
        Assertions.assertThat(this.writtenEndpointLifecycleTransitions).containsExactly(automaticDisablement(1L, transitionId, 21, "2026-01-02T12:00:05.123Z"), rebuiltEndpointLifecycleTransition);
        this.assertWritesAndRecords(2, rebuiltEndpointLifecycleTransition);
    }

    @Test
    void recordsAnUnknownWriteOnceWhenALaterRevisionExists() {
        this.returnWriteResults(false);
        this.returnLatestAfterTheFirstRead(stored(2L, EndpointLifecycleState.RECOVERING));
        Mockito.when(this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L)).thenAnswer(_ -> this.writtenEndpointLifecycleTransitions.stream().findFirst());

        this.evaluate();

        this.assertWritesAndRecords(1, this.writtenEndpointLifecycleTransitions.getFirst());
    }

    @Test
    void decidesAgainWhenAnotherWriterStoredTheAttemptedAndALaterRevision() {
        this.returnWriteResults(false);
        this.returnLatestAfterTheFirstRead(stored(2L, EndpointLifecycleState.MANUALLY_DISABLED));
        Mockito.when(this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L)).thenReturn(Optional.of(stored(1L, EndpointLifecycleState.ENABLED)));

        this.evaluate();

        this.assertWritesAndRecords(1);
    }

    @Test
    void failsWhenTheAttemptedRevisionIsMissingBelowALaterRevision() {
        this.returnWriteResults(false);
        this.returnLatestAfterTheFirstRead(stored(2L, EndpointLifecycleState.MANUALLY_DISABLED));
        Mockito.when(this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L)).thenReturn(Optional.empty());

        this.assertNotConfirmed();
        this.assertWritesAndRecords(1);
    }

    @Test
    void failsAfterTenUndecidedCycles() {
        this.returnWriteResults(false);

        this.assertNotConfirmed();
        this.assertWritesAndRecords(10);
    }

    @Test
    void failsWithoutAWriteAtTheHighestRevision() {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(stored(Long.MAX_VALUE, EndpointLifecycleState.ENABLED)));

        this.assertNotConfirmed();
        this.assertWritesAndRecords(0);
    }

    @Test
    void failsWithoutAWriteForAMissingOrInconsistentHealthRecord() {
        EndpointHealth inconsistentEndpointHealth = new EndpointHealth(ENDPOINT_HEALTH_KEY, FAILING_ENDPOINT_HEALTH.revision(), FAILING_ENDPOINT_HEALTH.state(), FAILING_ENDPOINT_HEALTH.transitionedAt(), FAILING_ENDPOINT_HEALTH.newestAttemptedAt(), null, FAILING_ENDPOINT_HEALTH.consecutiveFailures(), FAILING_ENDPOINT_HEALTH.consecutiveSuccesses(), FAILING_ENDPOINT_HEALTH.signals());
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty(), Optional.of(inconsistentEndpointHealth));

        this.assertNotConfirmed();
        this.assertNotConfirmed();
        this.assertWritesAndRecords(0);
    }

    @Test
    void propagatesAFailedLifecycleRead() {
        IllegalStateException exception = new IllegalStateException("Endpoint lifecycle read failed");
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenThrow(exception);

        Assertions.assertThatThrownBy(this::evaluate).isSameAs(exception);
        this.assertWritesAndRecords(0);
    }

    @Test
    void propagatesAFailedHealthRead() {
        IllegalStateException exception = new IllegalStateException("Endpoint health persistence not confirmed");
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenThrow(exception);

        Assertions.assertThatThrownBy(this::evaluate).isSameAs(exception);
        this.assertWritesAndRecords(0);
    }

    @Test
    void stopsAfterAnInterruptedWriteAndKeepsTheInterrupt() {
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            return false;
        });

        this.assertNotConfirmed();
        Assertions.assertThat(Thread.currentThread().isInterrupted()).isTrue();
        this.assertWritesAndRecords(1);
    }

    private void evaluate() {
        this.evaluate(AutomaticDisablementPropertiesFixtures.enabled());
    }

    private void evaluate(AutomaticDisablementProperties automaticDisablementProperties) {
        AutomaticLifecyclePolicy automaticLifecyclePolicy = new AutomaticLifecyclePolicy(automaticDisablementProperties, CircuitBreakerPropertiesFixtures.create());
        new AutomaticLifecycleService(this.endpointLifecycleRepository, this.endpointHealthRepository, this.endpointLifecycleTransitionRecorder, automaticLifecyclePolicy, this.clock).evaluate(ENDPOINT_HEALTH_KEY);
    }

    // The last result repeats.
    private void returnWriteResults(boolean... applied) {
        Mockito.when(this.endpointLifecycleRepository.insertIfAbsent(Mockito.any())).thenAnswer(invocationOnMock -> {
            this.writtenEndpointLifecycleTransitions.add(invocationOnMock.getArgument(0));
            return applied[Math.min(this.writtenEndpointLifecycleTransitions.size(), applied.length) - 1];
        });
    }

    private void returnLatestAfterTheFirstRead(EndpointLifecycleTransition endpointLifecycleTransition) {
        Mockito.when(this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty(), Optional.of(endpointLifecycleTransition));
    }

    private void assertNotConfirmed() {
        Assertions.assertThatThrownBy(this::evaluate).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Endpoint lifecycle evaluation not confirmed").hasNoCause();
    }

    private void assertWritesAndRecords(int expectedWrites, EndpointLifecycleTransition... expectedEndpointLifecycleTransitions) {
        Mockito.verify(this.endpointLifecycleRepository, Mockito.times(expectedWrites)).insertIfAbsent(Mockito.any());
        ArgumentCaptor<EndpointLifecycleTransition> argumentCaptor = ArgumentCaptor.forClass(EndpointLifecycleTransition.class);
        Mockito.verify(this.endpointLifecycleTransitionRecorder, Mockito.times(expectedEndpointLifecycleTransitions.length)).recordTransition(argumentCaptor.capture());
        Assertions.assertThat(argumentCaptor.getAllValues()).containsExactly(expectedEndpointLifecycleTransitions);
    }

    private static EndpointLifecycleTransition automaticDisablement(long revision, UUID transitionId, int failureCount, String transitionedAt) {
        String reason = "Sustained failure: " + failureCount + " consecutive retained failures. Failure period: 2026-01-01T12:00:00Z to 2026-01-02T12:00:00Z.";
        return new EndpointLifecycleTransition(ENDPOINT_HEALTH_KEY, revision, transitionId, EndpointLifecycleState.ENABLED, EndpointLifecycleState.AUTOMATICALLY_DISABLED, "gregor", EndpointLifecycleActorType.SYSTEM, reason, Instant.parse(transitionedAt));
    }

    private static EndpointLifecycleTransition stored(long revision, EndpointLifecycleState endpointLifecycleState) {
        return EndpointLifecycleTransitionFixtures.transition(ENDPOINT_HEALTH_KEY, revision, OTHER_TRANSITION_ID, EndpointLifecycleState.ENABLED, endpointLifecycleState);
    }
}
