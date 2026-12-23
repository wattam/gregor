package gregor.config;

import io.micrometer.common.KeyValue;
import org.jspecify.annotations.NullMarked;
import org.springframework.http.client.observation.ClientHttpObservationDocumentation;
import org.springframework.http.client.observation.ClientRequestObservationContext;
import org.springframework.http.client.observation.DefaultClientRequestObservationConvention;

public class WebhookClientRequestObservationConvention extends DefaultClientRequestObservationConvention {

    // The default value is the receiver host.
    @Override
    @NullMarked
    protected KeyValue clientName(ClientRequestObservationContext clientRequestObservationContext) {
        return KeyValue.of(ClientHttpObservationDocumentation.LowCardinalityKeyNames.CLIENT_NAME, KeyValue.NONE_VALUE);
    }
}
