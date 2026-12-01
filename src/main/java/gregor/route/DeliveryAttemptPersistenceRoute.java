package gregor.route;

import gregor.avro.ConfluentAvroValueReader;
import gregor.service.DeliveryAttemptPersistenceService;
import lombok.RequiredArgsConstructor;
import org.apache.camel.Exchange;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class DeliveryAttemptPersistenceRoute extends BaseRoute {

    private final ConfluentAvroValueReader confluentAvroValueReader;
    private final DeliveryAttemptPersistenceService deliveryAttemptPersistenceService;

    @Override
    public void configure() {
        super.configureErrorHandler();
        String routeId = super.kafkaConsumerUri(WebhookRoute.PERSIST_DELIVERY_ATTEMPT_TOPIC);
        String consumerUri = routeId + "&kafkaClientFactory=#bean:deliveryAttemptKafkaClientFactory";

        // @formatter:off
        super.routeDefinition(consumerUri, routeId, byte[].class)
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
