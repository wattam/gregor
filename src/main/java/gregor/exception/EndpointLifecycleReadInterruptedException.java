package gregor.exception;

public class EndpointLifecycleReadInterruptedException extends RuntimeException {

    public EndpointLifecycleReadInterruptedException() {
        super("Endpoint lifecycle read was interrupted");
    }
}
