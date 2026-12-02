package gregor.route;

import gregor.avro.ConfluentAvroValueReader;
import gregor.config.properties.KafkaConcurrencyProperties;
import gregor.service.DeliveryAttemptPersistenceService;
import lombok.RequiredArgsConstructor;
import org.apache.camel.Exchange;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class DeliveryAttemptPersistenceRoute extends BaseRoute {

    private final ConfluentAvroValueReader confluentAvroValueReader;
    private final DeliveryAttemptPersistenceService deliveryAttemptPersistenceService;
    private final KafkaConcurrencyProperties kafkaConcurrencyProperties;

    @Override
    public void configure() {
        super.configureErrorHandler();

        // @formatter:off
        super.kafkaConsumerRoute(WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC, this.kafkaConcurrencyProperties.deliveryAttemptConcurrency(), "deliveryAttemptKafkaClientFactory")
            .process(this::persistAttempt)
            .process(super::commitPersistenceOffset);
        // @formatter:on
    }

    private void persistAttempt(Exchange exchange) {
        super.requireManualCommit(exchange, "Delivery attempt Kafka manual commit is missing");
        byte[] valueBytes = (byte[]) exchange.getMessage().getBody();
        this.deliveryAttemptPersistenceService.persist(this.confluentAvroValueReader.readDeliveryAttempt(valueBytes));
    }
}
