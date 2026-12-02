package gregor.route;

import gregor.config.properties.KafkaConcurrencyProperties;
import gregor.service.DeadLetterOccurrenceService;
import lombok.RequiredArgsConstructor;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.component.kafka.KafkaConstants;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class DeadLetterOccurrenceRoute extends BaseRoute {

    private final DeadLetterOccurrenceService deadLetterOccurrenceService;
    private final KafkaConcurrencyProperties kafkaConcurrencyProperties;

    @Override
    public void configure() {
        super.configureErrorHandler();

        // @formatter:off
        super.kafkaConsumerRoute(WebhookRoute.WEBHOOK_EVENT_DEAD_LETTER_TOPIC, this.kafkaConcurrencyProperties.deadLetterConcurrency(), "deadLetterKafkaClientFactory")
            .process(this::persistOccurrence)
            .process(super::commitPersistenceOffset);
        // @formatter:on
    }

    private void persistOccurrence(Exchange exchange) {
        super.requireManualCommit(exchange, "Dead-letter Kafka manual commit is missing");
        Message message = exchange.getMessage();
        this.deadLetterOccurrenceService.persistKafkaRecord((byte[]) message.getBody(), message.getHeader(KafkaConstants.TIMESTAMP));
    }
}
