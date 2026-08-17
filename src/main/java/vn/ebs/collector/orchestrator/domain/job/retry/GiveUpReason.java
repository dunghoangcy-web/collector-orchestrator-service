package vn.ebs.collector.orchestrator.domain.job.retry;

/**
 * Why a job stopped retrying and went to the dead-letter queue. Names must exactly match the
 * {@code reason_code} CHECK constraint values in {@code V3__job_retry_dead_letter.sql}.
 */
public enum GiveUpReason {
    NON_RETRYABLE_ERROR,
    RETRY_BUDGET_EXHAUSTED,
    CONTRACT_REJECTED,
    MISSING_ERROR_CONTRACT,
    DISPATCH_UNRESOLVABLE
}
