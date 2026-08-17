package vn.ebs.collector.orchestrator.domain.job.retry;

/** A side-effecting cleanup a {@link RetryDecision.Retry} asks the caller to perform before requeue. */
public enum RepairAction {
    /** The source's stored cursor is stale relative to this failure and must be cleared. */
    CLEAR_SOURCE_CURSOR
}
