package gregor.repository;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.cql.StatementBuilder;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.springframework.data.cassandra.core.InsertOptions;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
final class ConditionalWriteSettings {

    private static final ConsistencyLevel CONSISTENCY_LEVEL = DefaultConsistencyLevel.LOCAL_QUORUM;
    private static final ConsistencyLevel SERIAL_CONSISTENCY_LEVEL = DefaultConsistencyLevel.LOCAL_SERIAL;
    private static final boolean TRACING = false;
    private static final boolean IDEMPOTENT = false;

    static final InsertOptions IF_NOT_EXISTS_INSERT_OPTIONS = InsertOptions.builder().consistencyLevel(CONSISTENCY_LEVEL).serialConsistencyLevel(SERIAL_CONSISTENCY_LEVEL).tracing(TRACING).idempotent(IDEMPOTENT).ifNotExists(true).build();

    static <BuilderT extends StatementBuilder<BuilderT, StatementT>, StatementT extends Statement<StatementT>> StatementT build(BuilderT statementBuilder) {
        return statementBuilder.setConsistencyLevel(CONSISTENCY_LEVEL).setSerialConsistencyLevel(SERIAL_CONSISTENCY_LEVEL).setTracing(TRACING).setIdempotence(IDEMPOTENT).build();
    }
}
