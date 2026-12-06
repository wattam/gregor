package gregor.component;

import gregor.avro.WebhookEvent;
import lombok.RequiredArgsConstructor;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class WebhookEventPublisher {

    private final ProducerTemplate producerTemplate;

    public void publish(String topicName, WebhookEvent webhookEvent) {
        try {
            this.producerTemplate.sendBodyAndHeader("kafka:" + topicName, webhookEvent, KafkaConstants.KEY, webhookEvent.getEndpointId());
        } catch (RuntimeException exception) {
            Interrupts.restoreIfNeeded(exception);
            throw exception;
        }
    }
}
