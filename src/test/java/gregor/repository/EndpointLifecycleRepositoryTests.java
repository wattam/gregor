package gregor.repository;

import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.entity.EndpointLifecycleState;
import gregor.entity.EndpointLifecycleTransitionFixtures;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;

class EndpointLifecycleRepositoryTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;

    private final ObjectProvider<CassandraStore> cassandraStores = Mockito.mock();
    private final EndpointLifecycleRepository endpointLifecycleRepository = new EndpointLifecycleRepository(this.cassandraStores);

    @BeforeEach
    void interruptStorageAccess() {
        IllegalStateException illegalStateException = new IllegalStateException("private driver detail", new InterruptedException());
        illegalStateException.addSuppressed(new IllegalStateException("private bound value"));
        Mockito.when(this.cassandraStores.getObject()).thenThrow(illegalStateException);
    }

    @AfterEach
    void clearInterruption() {
        Thread.interrupted();
    }

    @Test
    void restoresInterruptionAndReportsReadFailuresWithoutDriverDetails() {
        assertReadFailure(() -> this.endpointLifecycleRepository.findCurrent(ENDPOINT_HEALTH_KEY));
        assertReadFailure(() -> this.endpointLifecycleRepository.findLatest(ENDPOINT_HEALTH_KEY));
        assertReadFailure(() -> this.endpointLifecycleRepository.findByRevision(ENDPOINT_HEALTH_KEY, 1L));
    }

    @Test
    void restoresInterruptionAndReportsAWriteFailureAsUnconfirmed() {
        Assertions.assertThat(this.endpointLifecycleRepository.insertIfAbsent(EndpointLifecycleTransitionFixtures.transition(1L, EndpointLifecycleState.ENABLED, EndpointLifecycleState.MANUALLY_DISABLED))).isFalse();
        Assertions.assertThat(Thread.interrupted()).isTrue();
    }

    private static void assertReadFailure(ThrowingCallable throwingCallable) {
        Assertions.assertThatThrownBy(throwingCallable).isExactlyInstanceOf(IllegalStateException.class).hasMessage("Endpoint lifecycle read failed").hasNoCause().satisfies(throwable -> Assertions.assertThat(throwable.getSuppressed()).isEmpty());
        Assertions.assertThat(Thread.interrupted()).isTrue();
    }
}
