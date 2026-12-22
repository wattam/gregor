package gregor.integration;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import gregor.avro.WebhookEnvelopeFixtures;
import gregor.avro.WebhookEvent;
import gregor.component.DeadLetterOccurrenceIds;
import gregor.config.KafkaConfiguration;
import gregor.config.properties.KafkaTopicProperties;
import gregor.dto.DeliveryKey;
import gregor.entity.DeadLetterOccurrence;
import gregor.repository.DeadLetterOccurrenceRepository;
import gregor.service.DeadLetterOccurrenceService;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.common.errors.TopicExistsException;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

final class ReplayTestStore implements AutoCloseable {

    private final String keyspace = "it_replay_" + UUID.randomUUID().toString().replace("-", "");

    String option() {
        return "--gregor.cassandra.keyspace=" + this.keyspace;
    }

    static DeadLetterOccurrence persist(LiveReplayApplication liveReplayApplication, WebhookEvent webhookEvent, Instant deadLetteredAt, int writerSchemaId) throws Exception {
        byte[] datumBytes = WebhookEnvelopeFixtures.writeDatum(webhookEvent);
        liveReplayApplication.get(DeadLetterOccurrenceService.class).persistKafkaRecord(WebhookEnvelopeFixtures.frame(writerSchemaId, datumBytes), deadLetteredAt.toEpochMilli());
        DeliveryKey deliveryKey = new DeliveryKey(UUID.fromString(webhookEvent.getTenantId()), UUID.fromString(webhookEvent.getEventId()), UUID.fromString(webhookEvent.getEndpointId()));
        return liveReplayApplication.get(DeadLetterOccurrenceRepository.class).findByDeliveryKeyAndReplayCount(deliveryKey, webhookEvent.getReplayCount()).orElseThrow();
    }

    static List<Row> commandRows(CassandraTestRows cassandraTestRows, UUID occurrenceId) {
        return cassandraTestRows.query("SELECT * FROM " + cassandraTestRows.table("dead_letter_occurrence") + " WHERE bucket = ? AND row_kind = 2 AND row_id = ?", DeadLetterOccurrenceIds.bucketForOccurrence(occurrenceId), occurrenceId);
    }

    static void ensureSourceTopic(AdminClient adminClient) throws Exception {
        KafkaConfiguration kafkaConfiguration = new KafkaConfiguration(new KafkaTopicProperties(12, 1, Duration.ofDays(7), Duration.ofDays(30)));
        try {
            adminClient.createTopics(List.of(kafkaConfiguration.webhookEventsTopic())).all().get(15, TimeUnit.SECONDS);
        } catch (ExecutionException executionException) {
            if (!(executionException.getCause() instanceof TopicExistsException)) {
                throw executionException;
            }
        }
    }

    void truncate(String table) {
        try (CqlSession cqlSession = LiveTestApplication.directSession()) {
            cqlSession.execute(SimpleStatement.newInstance("TRUNCATE " + this.keyspace + "." + table).setTimeout(Duration.ofSeconds(30)));
        }
    }

    @Override
    public void close() {
        try (CqlSession cqlSession = LiveTestApplication.directSession()) {
            cqlSession.execute("DROP KEYSPACE IF EXISTS " + this.keyspace);
        }
    }
}
