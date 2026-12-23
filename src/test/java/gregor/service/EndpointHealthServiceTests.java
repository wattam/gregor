package gregor.service;

import gregor.component.EndpointHealthTransitionRecorder;
import gregor.dto.DeliveryOutcome;
import gregor.entity.DeliveryAttempt;
import gregor.entity.EndpointHealth;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointHealthSignal;
import gregor.entity.EndpointHealthState;
import gregor.repository.EndpointHealthRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class EndpointHealthServiceTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final List<EndpointHealthSignal> ENDPOINT_HEALTH_SIGNALS = EndpointHealthFixtures.signals("FFF");
    private static final EndpointHealth FIRST_ENDPOINT_HEALTH = degraded(1L, ENDPOINT_HEALTH_SIGNALS.subList(0, 1));
    private static final EndpointHealth STORED_ENDPOINT_HEALTH = degraded(7L, ENDPOINT_HEALTH_SIGNALS.subList(0, 1));
    private static final EndpointHealth UPDATED_ENDPOINT_HEALTH = degraded(8L, ENDPOINT_HEALTH_SIGNALS.subList(0, 2));

    private final EndpointHealthRepository endpointHealthRepository = Mockito.mock(EndpointHealthRepository.class);
    private final EndpointHealthTransitionRecorder endpointHealthTransitionRecorder = Mockito.mock(EndpointHealthTransitionRecorder.class);
    private final EndpointHealthService endpointHealthService = new EndpointHealthService(this.endpointHealthRepository, this.endpointHealthTransitionRecorder);

    @Test
    void insertsTheFirstRecord() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty());
        Mockito.when(this.endpointHealthRepository.insertIfAbsent(FIRST_ENDPOINT_HEALTH)).thenReturn(true);

        this.endpointHealthService.project(attempt(0));

        this.verifyCalls(1, 1, 0);
        Mockito.verify(this.endpointHealthRepository).insertIfAbsent(FIRST_ENDPOINT_HEALTH);
        Mockito.verify(this.endpointHealthTransitionRecorder).recordTransition(null, FIRST_ENDPOINT_HEALTH);
        Mockito.verifyNoMoreInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void replacesTheExactRevisionThatWasRead() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(STORED_ENDPOINT_HEALTH));
        Mockito.when(this.endpointHealthRepository.replace(UPDATED_ENDPOINT_HEALTH, 7L)).thenReturn(true);

        this.endpointHealthService.project(attempt(1));

        this.verifyCalls(1, 0, 1);
        Mockito.verify(this.endpointHealthRepository).replace(UPDATED_ENDPOINT_HEALTH, 7L);
        Mockito.verify(this.endpointHealthTransitionRecorder).recordTransition(STORED_ENDPOINT_HEALTH, UPDATED_ENDPOINT_HEALTH);
        Mockito.verifyNoMoreInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void doesNotWriteAnAlreadyStoredSignal() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(STORED_ENDPOINT_HEALTH));

        this.endpointHealthService.project(attempt(0));

        this.verifyCalls(1, 0, 0);
        Mockito.verifyNoInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void recordsNoTransitionForADroppedSignal() {
        EndpointHealthSignal droppedEndpointHealthSignal = EndpointHealthFixtures.signal(9, EndpointHealthFixtures.FIRST_ATTEMPTED_AT.minus(Duration.ofHours(25)), DeliveryOutcome.SUCCEEDED);
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(STORED_ENDPOINT_HEALTH));

        this.endpointHealthService.project(EndpointHealthFixtures.storedAttempt(ENDPOINT_HEALTH_KEY, droppedEndpointHealthSignal, Map.of()));

        this.verifyCalls(1, 0, 0);
        Mockito.verifyNoInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void completesTheProjectionWhenTheMetricFails() {
        MeterRegistry failingMeterRegistry = Mockito.mock(
                MeterRegistry.class,
                _ -> {
                    throw new IllegalStateException("private metric detail");
                }
        );
        EndpointHealthService failingMetricEndpointHealthService = new EndpointHealthService(this.endpointHealthRepository, new EndpointHealthTransitionRecorder(failingMeterRegistry));
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty());
        Mockito.when(this.endpointHealthRepository.insertIfAbsent(FIRST_ENDPOINT_HEALTH)).thenReturn(true);

        failingMetricEndpointHealthService.project(attempt(0));

        this.verifyCalls(1, 1, 0);
    }

    @Test
    void resolvesAnUnknownInsertResultByReadingTheStoredSignal() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty()).thenReturn(Optional.of(FIRST_ENDPOINT_HEALTH));

        this.endpointHealthService.project(attempt(0));

        this.verifyCalls(2, 1, 0);
        Mockito.verifyNoInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void resolvesAnUnknownReplacementResultByReadingTheStoredSignal() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(STORED_ENDPOINT_HEALTH)).thenReturn(Optional.of(UPDATED_ENDPOINT_HEALTH));

        this.endpointHealthService.project(attempt(1));

        this.verifyCalls(2, 0, 1);
        Mockito.verifyNoInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void rebuildsTheUpdateFromTheRecordThatWonTheRace() {
        EndpointHealth mergedEndpointHealth = degraded(9L, ENDPOINT_HEALTH_SIGNALS);
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(STORED_ENDPOINT_HEALTH)).thenReturn(Optional.of(UPDATED_ENDPOINT_HEALTH));
        Mockito.when(this.endpointHealthRepository.replace(mergedEndpointHealth, 8L)).thenReturn(true);

        this.endpointHealthService.project(attempt(2));

        this.verifyCalls(2, 0, 2);
        Mockito.verify(this.endpointHealthRepository).replace(mergedEndpointHealth, 8L);
        Mockito.verify(this.endpointHealthTransitionRecorder).recordTransition(UPDATED_ENDPOINT_HEALTH, mergedEndpointHealth);
        Mockito.verifyNoMoreInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void failsAfterTenUnconfirmedWrites() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty());

        assertNotConfirmed(Assertions.catchThrowable(() -> this.endpointHealthService.project(attempt(0))));

        this.verifyCalls(10, 10, 0);
        Mockito.verifyNoInteractions(this.endpointHealthTransitionRecorder);
    }

    @Test
    void propagatesAReadFailureWithoutWriting() {
        IllegalStateException exception = new IllegalStateException("Endpoint health persistence not confirmed");
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenThrow(exception);

        Assertions.assertThatThrownBy(() -> this.endpointHealthService.project(attempt(0))).isSameAs(exception);

        this.verifyCalls(1, 0, 0);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void failsForAnInconsistentRecordWithoutWriting(int signalIndex) {
        EndpointHealth inconsistentEndpointHealth = EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, 7L, EndpointHealthState.DEGRADED, EndpointHealthFixtures.FIRST_ATTEMPTED_AT, -1, 0, ENDPOINT_HEALTH_SIGNALS.subList(0, 1));
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.of(inconsistentEndpointHealth));

        // Index 0 is already stored. Index 1 is new.
        assertNotConfirmed(Assertions.catchThrowable(() -> this.endpointHealthService.project(attempt(signalIndex))));

        this.verifyCalls(1, 0, 0);
    }

    @Test
    void failsAnInterruptedThreadBeforeReading() {
        Thread.currentThread().interrupt();

        this.assertInterruptedFailure();

        Mockito.verifyNoInteractions(this.endpointHealthRepository);
    }

    @Test
    void startsNoFurtherCycleAfterAnInterruptedWrite() {
        Mockito.when(this.endpointHealthRepository.findByKey(ENDPOINT_HEALTH_KEY)).thenReturn(Optional.empty());
        Mockito.when(this.endpointHealthRepository.insertIfAbsent(FIRST_ENDPOINT_HEALTH)).thenAnswer(_ -> {
            Thread.currentThread().interrupt();
            return false;
        });

        this.assertInterruptedFailure();

        this.verifyCalls(1, 1, 0);
    }

    private void assertInterruptedFailure() {
        Throwable failure;
        boolean interrupted;
        try {
            failure = Assertions.catchThrowable(() -> this.endpointHealthService.project(attempt(0)));
        } finally {
            interrupted = Thread.interrupted();
        }
        Assertions.assertThat(interrupted).isTrue();
        assertNotConfirmed(failure);
    }

    private void verifyCalls(int reads, int inserts, int replacements) {
        Mockito.verify(this.endpointHealthRepository, Mockito.times(reads)).findByKey(ENDPOINT_HEALTH_KEY);
        Mockito.verify(this.endpointHealthRepository, Mockito.times(inserts)).insertIfAbsent(Mockito.any());
        Mockito.verify(this.endpointHealthRepository, Mockito.times(replacements)).replace(Mockito.any(), Mockito.anyLong());
        Mockito.verifyNoMoreInteractions(this.endpointHealthRepository);
    }

    private static void assertNotConfirmed(Throwable failure) {
        Assertions.assertThat(failure).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Endpoint health persistence not confirmed").hasNoCause();
        Assertions.assertThat(failure.getSuppressed()).isEmpty();
    }

    private static DeliveryAttempt attempt(int signalIndex) {
        return EndpointHealthFixtures.storedAttempt(ENDPOINT_HEALTH_KEY, ENDPOINT_HEALTH_SIGNALS.get(signalIndex), Map.of("type", "HTTP_FAILURE"));
    }

    private static EndpointHealth degraded(long revision, List<EndpointHealthSignal> endpointHealthSignals) {
        return EndpointHealthFixtures.health(ENDPOINT_HEALTH_KEY, revision, EndpointHealthState.DEGRADED, EndpointHealthFixtures.FIRST_ATTEMPTED_AT, endpointHealthSignals.size(), 0, endpointHealthSignals);
    }
}
