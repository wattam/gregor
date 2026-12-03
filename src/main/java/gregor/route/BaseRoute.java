package gregor.route;

import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.model.RouteDefinition;
import org.apache.kafka.common.errors.InterruptException;

import java.util.Objects;

@SuppressWarnings("SameParameterValue")
public abstract class BaseRoute extends RouteBuilder {

    protected static final String MANUAL_COMMIT_METADATA_ERROR = "Kafka manual commit metadata is missing or invalid";

    protected void configureErrorHandler() {
        super.errorHandler(super.defaultErrorHandler().disableRedelivery());
        super.onException(Exception.class).maximumRedeliveries(0).logStackTrace(true).log(LoggingLevel.ERROR, "Route processing failed [routeId=${routeId}]");
    }

    protected RouteDefinition routeDefinition(String uri, Class<?> inputType) {
        return this.routeDefinition(uri, uri, inputType);
    }

    private RouteDefinition routeDefinition(String uri, String routeId, Class<?> inputType) {
        return super.from(uri).routeId(routeId).inputType(inputType);
    }

    protected String kafkaProducerUri(String topicName) {
        return "kafka:" + topicName;
    }

    protected RouteDefinition kafkaConsumerRoute(String topicName, int consumersCount) {
        return this.kafkaConsumerRoute(topicName, consumersCount, null);
    }

    protected RouteDefinition kafkaConsumerRoute(String topicName, int consumersCount, String kafkaClientFactoryBeanName) {
        String routeId = this.kafkaProducerUri(topicName) + "?groupId=" + topicName;
        String consumerUri = routeId + "&consumersCount=" + consumersCount;
        if (Objects.nonNull(kafkaClientFactoryBeanName)) {
            consumerUri += "&kafkaClientFactory=#bean:" + kafkaClientFactoryBeanName;
        }
        return this.routeDefinition(consumerUri, routeId, byte[].class);
    }

    protected KafkaManualCommit requireManualCommit(Exchange exchange, String errorMessage) {
        if (exchange.getMessage().getHeader(KafkaConstants.MANUAL_COMMIT) instanceof KafkaManualCommit kafkaManualCommit) {
            return kafkaManualCommit;
        }
        throw new IllegalStateException(errorMessage);
    }

    protected void commitPersistenceOffset(Exchange exchange) {
        try {
            this.commitOffset(exchange);
        } catch (RuntimeException exception) {
            for (Throwable throwable = exception; Objects.nonNull(throwable); throwable = throwable.getCause()) {
                if (throwable instanceof InterruptedException || throwable instanceof InterruptException) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            throw new IllegalStateException("Kafka persistence offset commit failed");
        }
    }

    protected void commitOffset(Exchange exchange) {
        this.requireManualCommit(exchange, MANUAL_COMMIT_METADATA_ERROR).commit();
    }
}
