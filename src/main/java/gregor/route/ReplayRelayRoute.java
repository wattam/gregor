package gregor.route;

import gregor.service.ReplayRelayService;
import lombok.RequiredArgsConstructor;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@SuppressWarnings("unused")
public class ReplayRelayRoute extends RouteBuilder {

    private final ReplayRelayService replayRelayService;

    @Override
    public void configure() {
        // @formatter:off
        super.from("timer:replay-commands?delay=1000&period=1000&fixedRate=false&synchronous=true").routeId("replay-command-relay")
            .process(this::relayPending);
        // @formatter:on
    }

    private void relayPending(Exchange exchange) {
        this.replayRelayService.relayPending();
    }
}
