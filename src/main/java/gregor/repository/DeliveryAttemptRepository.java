package gregor.repository;

import gregor.entity.DeliveryAttempt;
import gregor.entity.DeliveryAttemptKey;
import org.springframework.data.cassandra.repository.CassandraRepository;

public interface DeliveryAttemptRepository extends DeliveryAttemptWrites, CassandraRepository<DeliveryAttempt, DeliveryAttemptKey> {}
