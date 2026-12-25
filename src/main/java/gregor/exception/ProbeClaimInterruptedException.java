package gregor.exception;

public class ProbeClaimInterruptedException extends RuntimeException {

    public ProbeClaimInterruptedException() {
        super("Probe claim was interrupted");
    }
}
