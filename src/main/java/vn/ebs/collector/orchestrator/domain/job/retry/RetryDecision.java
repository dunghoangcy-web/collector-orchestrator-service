package vn.ebs.collector.orchestrator.domain.job.retry;

import java.time.Duration;
import java.util.Set;

/** Outcome of {@link RetryPolicy#decide}: either requeue after a delay, or give up for good. */
public sealed interface RetryDecision {

    /** Requeue the job after {@code delay}, applying {@code repairs} first (e.g. clearing a stale cursor). */
    record Retry(Duration delay, Set<RepairAction> repairs) implements RetryDecision {
    }

    /** Stop retrying; the job moves to the dead-letter queue with {@code reason}. */
    record GiveUp(GiveUpReason reason) implements RetryDecision {
    }
}
