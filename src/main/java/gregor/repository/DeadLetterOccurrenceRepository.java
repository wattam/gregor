package gregor.repository;

import gregor.entity.DeadLetterOccurrence;
import gregor.entity.DeadLetterOccurrenceKey;
import org.springframework.data.cassandra.repository.CassandraRepository;

public interface DeadLetterOccurrenceRepository extends DeadLetterOccurrenceOperations, CassandraRepository<DeadLetterOccurrence, DeadLetterOccurrenceKey> {}
