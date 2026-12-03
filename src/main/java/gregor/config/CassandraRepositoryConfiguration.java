package gregor.config;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import gregor.config.properties.CassandraStoreProperties;
import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeliveryAttempt;
import gregor.repository.CassandraStore;
import gregor.repository.DeliveryAttemptRepository;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.cassandra.CassandraManagedTypes;
import org.springframework.data.cassandra.SessionFactory;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.data.cassandra.core.convert.MappingCassandraConverter;
import org.springframework.data.cassandra.core.mapping.CassandraMappingContext;
import org.springframework.data.cassandra.repository.config.EnableCassandraRepositories;

@Configuration(proxyBeanMethods = false)
@EnableCassandraRepositories(basePackageClasses = DeliveryAttemptRepository.class)
public class CassandraRepositoryConfiguration {

    @Bean
    public CassandraMappingContext cassandraMappingContext() {
        CassandraMappingContext cassandraMappingContext = new CassandraMappingContext();
        cassandraMappingContext.setManagedTypes(CassandraManagedTypes.from(DeliveryAttempt.class, DeadLetterOccurrence.class));
        return cassandraMappingContext;
    }

    @Bean
    public MappingCassandraConverter cassandraConverter(CassandraMappingContext cassandraMappingContext) {
        return new MappingCassandraConverter(cassandraMappingContext);
    }

    @Bean
    public CassandraTemplate cassandraTemplate(ObjectProvider<CassandraStore> cassandraStores, CassandraStoreProperties cassandraStoreProperties, MappingCassandraConverter mappingCassandraConverter) {
        CqlIdentifier keyspace = CqlIdentifier.fromInternal(cassandraStoreProperties.keyspace());
        mappingCassandraConverter.getMappingContext().getRequiredPersistentEntity(DeliveryAttempt.class).setKeyspace(keyspace);
        mappingCassandraConverter.getMappingContext().getRequiredPersistentEntity(DeadLetterOccurrence.class).setKeyspace(keyspace);
        SessionFactory sessionFactory = () -> cassandraStores.getObject().cqlSession();
        return new CassandraTemplate(sessionFactory, mappingCassandraConverter);
    }
}
