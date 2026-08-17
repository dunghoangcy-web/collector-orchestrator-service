package vn.ebs.collector.orchestrator.domain.job.retry;

/**
 * How a failure's error code behaves under retry, independent of the current attempt budget.
 * {@link RetryPolicy#decide} turns this into a concrete {@link RetryDecision}.
 */
public enum RetryClass {
    /** Transient by nature — always worth another attempt while budget remains. */
    ALWAYS_RETRY,
    /** Deterministic outcome — retrying would reproduce the same failure. */
    NEVER_RETRY,
    /** The producer's {@code retryable} flag is the source of truth for this error code. */
    PRODUCER_DECIDES,
    /** Failure stems from orchestrator-local state (cursor/lease) that a repair can clear. */
    STALE_LOCAL_STATE
}
