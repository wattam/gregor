package gregor.repository;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.BoundStatementBuilder;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import gregor.component.EndpointHealthCursorCodec;
import gregor.dto.EndpointHealthCursor;
import gregor.dto.EndpointHealthItemResponse;
import gregor.dto.EndpointHealthPageResponse;
import gregor.dto.EndpointHealthQuery;
import gregor.entity.EndpointHealthFixtures;
import gregor.entity.EndpointHealthKey;
import gregor.service.EndpointHealthQueryService;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

class EndpointHealthRepositoryTests {

    private static final long TOKEN = 7L;
    private static final EndpointHealthQuery FIRST_PAGE_QUERY = new EndpointHealthQuery(null, null, 2, null);
    // Cassandra returns keys that share a token in unsigned byte order.
    private static final List<EndpointHealthKey> ENDPOINT_HEALTH_KEYS = List.of(
            key("00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000001"),
            key("00000000-0000-0000-0000-000000000001", "7fffffff-0000-0000-0000-000000000000"),
            key("00000000-0000-0000-0000-000000000001", "80000000-0000-0000-0000-000000000000"),
            key("80000000-0000-0000-0000-000000000000", "00000000-0000-0000-0000-000000000001"),
            key("80000000-0000-0000-0000-000000000000", "ffffffff-0000-0000-0000-000000000000")
    );

    private final CqlSession cqlSession = Mockito.mock(CqlSession.class);
    private final ObjectProvider<CassandraStore> cassandraStores = Mockito.mock();
    private final EndpointHealthRepository endpointHealthRepository = new EndpointHealthRepository(this.cassandraStores);

    @Test
    void traversesMoreEqualTokenRowsThanOnePageHoldsWithoutLossOrDuplicates() {
        this.useStore();
        List<Row> rows = ENDPOINT_HEALTH_KEYS.stream().map(EndpointHealthRepositoryTests::unreadableRow).toList();
        this.returnRows(rows::iterator);
        EndpointHealthQueryService endpointHealthQueryService = new EndpointHealthQueryService(this.endpointHealthRepository);

        List<Integer> pageSizes = new ArrayList<>();
        List<EndpointHealthKey> returnedEndpointHealthKeys = new ArrayList<>();
        EndpointHealthCursor endpointHealthCursor = null;
        do {
            EndpointHealthPageResponse endpointHealthPageResponse = endpointHealthQueryService.list(new EndpointHealthQuery(null, null, 2, endpointHealthCursor));
            pageSizes.add(endpointHealthPageResponse.items().size());
            endpointHealthPageResponse.items().stream().map(EndpointHealthRepositoryTests::key).forEach(returnedEndpointHealthKeys::add);
            endpointHealthCursor = Objects.isNull(endpointHealthPageResponse.nextCursor()) ? null : EndpointHealthCursorCodec.decode(endpointHealthPageResponse.nextCursor());
        } while (Objects.nonNull(endpointHealthCursor) && pageSizes.size() < ENDPOINT_HEALTH_KEYS.size());

        Assertions.assertThat(pageSizes).containsExactly(2, 2, 1);
        Assertions.assertThat(returnedEndpointHealthKeys).containsExactlyElementsOf(ENDPOINT_HEALTH_KEYS);
    }

    @Test
    void stopsReadingWhenTheRequestedRecordsAreCollected() {
        this.useStore();
        Iterator<Row> rows = ENDPOINT_HEALTH_KEYS.subList(0, 3).stream().map(EndpointHealthRepositoryTests::unreadableRow).toList().iterator();
        // The driver fetches another page when hasNext or next passes the current page.
        this.returnRows(() -> new Iterator<>() {
            @Override
            public boolean hasNext() {
                if (!rows.hasNext()) {
                    throw new AssertionError("Read past the requested records");
                }
                return true;
            }

            @Override
            public Row next() {
                return rows.next();
            }
        });

        Assertions.assertThat(this.endpointHealthRepository.findStored(FIRST_PAGE_QUERY, 3))
                .hasSize(3)
                .allSatisfy(storedEndpointHealth -> {
                    Assertions.assertThat(storedEndpointHealth.token()).isEqualTo(TOKEN);
                    Assertions.assertThat(storedEndpointHealth.endpointHealth()).isNull();
                });
    }

    @Test
    void reportsAFailureDuringIterationWithoutDriverDetails() {
        this.useStore();
        this.returnRows(() -> {
            throw new DriverTimeoutException("private driver detail");
        });

        assertReadFailure(() -> this.endpointHealthRepository.findStored(FIRST_PAGE_QUERY, 3));
    }

    @Test
    void restoresInterruptionAndReportsReadFailuresWithoutDriverDetails() {
        IllegalStateException exception = new IllegalStateException("private driver detail", new InterruptedException());
        exception.addSuppressed(new IllegalStateException("private bound value"));
        Mockito.when(this.cassandraStores.getObject()).thenThrow(exception);
        try {
            assertReadFailure(() -> this.endpointHealthRepository.findStoredByKey(EndpointHealthFixtures.ENDPOINT_HEALTH_KEY));
            Assertions.assertThat(Thread.interrupted()).isTrue();
            assertReadFailure(() -> this.endpointHealthRepository.findStored(FIRST_PAGE_QUERY, 3));
            Assertions.assertThat(Thread.interrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private void useStore() {
        Mockito.when(this.cqlSession.prepare(Mockito.anyString())).thenAnswer(_ -> preparedStatement());
        CassandraStore cassandraStore = CassandraStore.initialize(this.cqlSession, "gregor");
        Mockito.when(this.cassandraStores.getObject()).thenReturn(cassandraStore);
    }

    private void returnRows(Iterable<Row> rows) {
        ResultSet resultSet = Mockito.mock(ResultSet.class);
        Mockito.when(resultSet.iterator()).thenAnswer(_ -> rows.iterator());
        Mockito.when(this.cqlSession.execute(Mockito.<Statement<?>>any())).thenReturn(resultSet);
    }

    private static PreparedStatement preparedStatement() {
        BoundStatement boundStatement = Mockito.mock(BoundStatement.class, Mockito.RETURNS_SELF);
        BoundStatementBuilder boundStatementBuilder = Mockito.mock(BoundStatementBuilder.class, Mockito.RETURNS_SELF);
        Mockito.doReturn(boundStatement).when(boundStatementBuilder).build();
        PreparedStatement preparedStatement = Mockito.mock(PreparedStatement.class);
        Mockito.when(preparedStatement.boundStatementBuilder()).thenReturn(boundStatementBuilder);
        Mockito.when(preparedStatement.bind()).thenReturn(boundStatement);
        return preparedStatement;
    }

    // Every health column is null.
    private static Row unreadableRow(EndpointHealthKey endpointHealthKey) {
        Row row = Mockito.mock(Row.class);
        Mockito.when(row.getUuid("tenant_id")).thenReturn(endpointHealthKey.tenantId());
        Mockito.when(row.getUuid("endpoint_id")).thenReturn(endpointHealthKey.endpointId());
        Mockito.when(row.getLong("partition_token")).thenReturn(TOKEN);
        return row;
    }

    private static EndpointHealthKey key(EndpointHealthItemResponse endpointHealthItemResponse) {
        return new EndpointHealthKey(endpointHealthItemResponse.tenantId(), endpointHealthItemResponse.endpointId());
    }

    private static EndpointHealthKey key(String tenantId, String endpointId) {
        return new EndpointHealthKey(UUID.fromString(tenantId), UUID.fromString(endpointId));
    }

    private static void assertReadFailure(Runnable read) {
        Assertions.assertThatThrownBy(read::run)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessage("Endpoint health read failed")
                .hasNoCause()
                .satisfies(failure -> Assertions.assertThat(failure.getSuppressed()).isEmpty());
    }
}
