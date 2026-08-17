package vn.ebs.collector.orchestrator.domain.job.retry;

/**
 * Everything {@link RetryPolicy#decide} needs to judge a single failed attempt.
 *
 * @param errorCode              the crawler-reported error code, or {@code null} when the producer
 *                               failed to publish an {@code ExecutionError} on a FAILED summary
 * @param producerRetryable      the producer's own {@code retryable} flag, or {@code null} when absent
 * @param retryAfterSeconds      producer-supplied floor for the backoff delay, or {@code null}
 * @param requestCarriedCursor   whether the failed request was dispatched with a non-null source cursor
 * @param attemptNo              the attempt number that just failed (1-based)
 * @param maxAttempts            the job's configured attempt budget
 */
public record FailureContext(
        String errorCode,
        Boolean producerRetryable,
        Integer retryAfterSeconds,
        boolean requestCarriedCursor,
        int attemptNo,
        int maxAttempts
) {
}
