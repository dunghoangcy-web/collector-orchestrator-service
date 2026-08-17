package vn.ebs.collector.orchestrator.domain.error;

/** Pure domain error signal — no HTTP concept here; the API layer maps {@link OrchestratorErrorCode} to a status. */
public class OrchestratorException extends RuntimeException {

    private final OrchestratorErrorCode code;
    private final transient Object details;

    public OrchestratorException(OrchestratorErrorCode code, String message) {
        this(code, message, null);
    }

    public OrchestratorException(OrchestratorErrorCode code, String message, Object details) {
        super(message);
        this.code = code;
        this.details = details;
    }

    public OrchestratorErrorCode code() {
        return code;
    }

    public Object details() {
        return details;
    }
}
