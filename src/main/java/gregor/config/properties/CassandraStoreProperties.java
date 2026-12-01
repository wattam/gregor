package gregor.config.properties;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("gregor.cassandra")
public record CassandraStoreProperties(@NotNull @Pattern(regexp = "[a-z][a-z0-9_]{0,47}") String keyspace) {
}
