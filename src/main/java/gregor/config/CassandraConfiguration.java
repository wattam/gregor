package gregor.config;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.config.DefaultDriverOption;
import com.datastax.oss.driver.internal.core.specex.NoSpeculativeExecutionPolicy;
import gregor.config.properties.CassandraStoreProperties;
import gregor.repository.CassandraStore;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.cassandra.autoconfigure.DriverConfigLoaderBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;

import java.util.List;

@Configuration(proxyBeanMethods = false)
public class CassandraConfiguration {

    @Lazy
    @Bean
    public CassandraStore cassandraStore(ObjectProvider<CqlSession> cqlSessions, CassandraStoreProperties cassandraStoreProperties) {
        try {
            return CassandraStore.initialize(cqlSessions.getObject(), cassandraStoreProperties.keyspace());
        } catch (RuntimeException exception) {
            throw new IllegalStateException("Cassandra store initialization failed");
        }
    }

    @Bean
    public DriverConfigLoaderBuilderCustomizer cassandraDriverConfigLoaderBuilderCustomizer() {
        return programmaticDriverConfigLoaderBuilder -> programmaticDriverConfigLoaderBuilder
                .withString(DefaultDriverOption.REQUEST_CONSISTENCY, DefaultConsistencyLevel.LOCAL_QUORUM.name())
                .withString(DefaultDriverOption.REQUEST_SERIAL_CONSISTENCY, DefaultConsistencyLevel.LOCAL_SERIAL.name())
                .withBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE, false)
                .withStringList(DefaultDriverOption.REQUEST_TRACKER_CLASSES, List.of())
                .withBoolean(DefaultDriverOption.REQUEST_LOG_WARNINGS, false)
                .withClass(DefaultDriverOption.RETRY_POLICY_CLASS, FallthroughRetryPolicy.class)
                .withClass(DefaultDriverOption.SPECULATIVE_EXECUTION_POLICY_CLASS, NoSpeculativeExecutionPolicy.class);
    }
}
