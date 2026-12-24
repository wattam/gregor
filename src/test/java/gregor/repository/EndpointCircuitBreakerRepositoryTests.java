package gregor.repository;

import gregor.entity.EndpointCircuitBreaker;
import gregor.entity.EndpointCircuitBreakerFixtures;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;

import java.time.Instant;

class EndpointCircuitBreakerRepositoryTests {

    private static final EndpointHealthKey ENDPOINT_HEALTH_KEY = EndpointHealthFixtures.ENDPOINT_HEALTH_KEY;
    private static final EndpointCircuitBreaker CLOSED_ENDPOINT_CIRCUIT_BREAKER = EndpointCircuitBreakerFixtures.closed(ENDPOINT_HEALTH_KEY, 2L, Instant.parse("2026-01-01T12:05:00Z"));

    private final ObjectProvider<CassandraStore> cassandraStores = Mockito.mock();
    private final EndpointCircuitBreakerRepository endpointCircuitBreakerRepository = new EndpointCircuitBreakerRepository(this.cassandraStores);

    @BeforeEach
    void interruptStorageAccess() {
        IllegalStateException exception = new IllegalStateException("private driver detail", new InterruptedException());
        exception.addSuppressed(new IllegalStateException("private bound value"));
        Mockito.when(this.cassandraStores.getObject()).thenThrow(exception);
    }

    @AfterEach
    void clearInterruption() {
        Thread.interrupted();
    }

    @Test
    void restoresInterruptionAndReportsAReadFailureWithoutDriverDetails() {
        Assertions.assertThatThrownBy(() -> this.endpointCircuitBreakerRepository.findByKey(ENDPOINT_HEALTH_KEY))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("Endpoint circuit breaker persistence not confirmed")
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
        Assertions.assertThat(Thread.interrupted()).isTrue();
    }

    @Test
    void restoresInterruptionAndReportsACurrentReadFailureWithoutDriverDetailsOrARetry() {
        Assertions.assertThatThrownBy(() -> this.endpointCircuitBreakerRepository.findCurrentByKey(ENDPOINT_HEALTH_KEY))
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("Endpoint circuit breaker read failed")
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
        Assertions.assertThat(Thread.interrupted()).isTrue();
        Mockito.verify(this.cassandraStores).getObject();
    }

    @Test
    void restoresInterruptionAndReportsWriteFailuresAsUnconfirmed() {
        Assertions.assertThat(this.endpointCircuitBreakerRepository.insertIfAbsent(CLOSED_ENDPOINT_CIRCUIT_BREAKER)).isFalse();
        Assertions.assertThat(Thread.interrupted()).isTrue();
        Assertions.assertThat(this.endpointCircuitBreakerRepository.replace(CLOSED_ENDPOINT_CIRCUIT_BREAKER, 1L)).isFalse();
        Assertions.assertThat(Thread.interrupted()).isTrue();
    }
}
