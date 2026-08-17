package vn.ebs.collector.orchestrator.domain.job.retry;

import java.time.Duration;
import java.util.Set;

/**
 * Pure decision function turning a failed attempt into a {@link RetryDecision}: requeue with a
 * backoff delay (and any repairs), or give up to the dead-letter queue with a reason. See
 * phase-03 design doc, section "Thuật toán decide", for the full derivation of this ordering.
 */
public final class RetryPolicy {

    /** Route-neutral give-up reason used when the completion listener rejects its own outgoing publish. */
    private static final String PUBLISH_CONTRACT_REJECTED = "PUBLISH_CONTRACT_REJECTED";

    private RetryPolicy() {
    }

    public static RetryDecision decide(FailureContext ctx, RetryClassifier classifier, RetryBackoff backoff) {
        if (ctx.errorCode() == null) {
            return new RetryDecision.GiveUp(GiveUpReason.MISSING_ERROR_CONTRACT);
        }
        if (ctx.errorCode().equals(PUBLISH_CONTRACT_REJECTED)) {
            return new RetryDecision.GiveUp(GiveUpReason.CONTRACT_REJECTED);
        }
        RetryClass retryClass = classifier.classify(ctx.errorCode());
        return switch (retryClass) {
            case NEVER_RETRY -> new RetryDecision.GiveUp(GiveUpReason.NON_RETRYABLE_ERROR);
            case ALWAYS_RETRY -> budget(ctx, backoff, Set.of());
            case PRODUCER_DECIDES -> decideProducerDecides(ctx, backoff);
            case STALE_LOCAL_STATE -> decideStaleLocalState(ctx, backoff);
        };
    }

    private static RetryDecision decideProducerDecides(FailureContext ctx, RetryBackoff backoff) {
        if (ctx.producerRetryable() == null) {
            return new RetryDecision.GiveUp(GiveUpReason.MISSING_ERROR_CONTRACT);
        }
        if (!ctx.producerRetryable()) {
            return new RetryDecision.GiveUp(GiveUpReason.NON_RETRYABLE_ERROR);
        }
        return budget(ctx, backoff, Set.of());
    }

    private static RetryDecision decideStaleLocalState(FailureContext ctx, RetryBackoff backoff) {
        if (ctx.producerRetryable() != null && ctx.producerRetryable()) {
            // Source-lease-busy: the producer says try again, no local repair needed.
            return budget(ctx, backoff, Set.of());
        }
        if (ctx.requestCarriedCursor()) {
            // Clear the stale cursor and try exactly once more without it.
            return budget(ctx, backoff, Set.of(RepairAction.CLEAR_SOURCE_CURSOR));
        }
        // Cursor already cleared on a previous attempt and it is still failing: give up.
        return new RetryDecision.GiveUp(GiveUpReason.NON_RETRYABLE_ERROR);
    }

    private static RetryDecision budget(FailureContext ctx, RetryBackoff backoff, Set<RepairAction> repairs) {
        if (ctx.attemptNo() >= ctx.maxAttempts()) {
            return new RetryDecision.GiveUp(GiveUpReason.RETRY_BUDGET_EXHAUSTED);
        }
        return new RetryDecision.Retry(backoffFor(ctx.attemptNo(), ctx.retryAfterSeconds(), backoff), repairs);
    }

    /**
     * {@code min(base * 2^(attemptNo-1), max)}, floored by {@code retryAfterSeconds} when the
     * producer supplied one — {@code retry_after} is a floor, never a ceiling, on the delay.
     */
    public static Duration backoffFor(int attemptNo, Integer retryAfterSeconds, RetryBackoff backoff) {
        Duration computed = backoff.base();
        for (int i = 1; i < attemptNo && computed.compareTo(backoff.max()) < 0; i++) {
            computed = computed.multipliedBy(2);
        }
        if (computed.compareTo(backoff.max()) > 0) {
            computed = backoff.max();
        }
        if (retryAfterSeconds == null) {
            return computed;
        }
        Duration floor = Duration.ofSeconds(retryAfterSeconds);
        return computed.compareTo(floor) >= 0 ? computed : floor;
    }
}
