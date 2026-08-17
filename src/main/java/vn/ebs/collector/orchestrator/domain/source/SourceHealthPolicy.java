package vn.ebs.collector.orchestrator.domain.source;

import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;

public final class SourceHealthPolicy {

    private SourceHealthPolicy() {
    }

    /**
     * COMPLETED always recovers (even with 0 published items — an incremental crawl with
     * nothing new since the cursor is healthy, not a failure). Only a degraded PARTIAL_SUCCESS
     * that published nothing counts as a failure. CANCELLED is an operator action, not a
     * crawl-quality signal, so it is neutral.
     */
    public static SourceHealthSignal signalFor(CrawlJobStatus terminalStatus, int itemsPublished) {
        return switch (terminalStatus) {
            case COMPLETED -> SourceHealthSignal.RECOVERY;
            case PARTIAL_SUCCESS -> itemsPublished > 0 ? SourceHealthSignal.RECOVERY : SourceHealthSignal.FAILURE;
            case FAILED, DEAD_LETTERED -> SourceHealthSignal.FAILURE;
            case CANCELLED, QUEUED, DISPATCHED, RUNNING -> SourceHealthSignal.NEUTRAL;
        };
    }

    public static boolean breachesThreshold(int consecutiveFailures, int failureThreshold) {
        return consecutiveFailures >= failureThreshold;
    }

    public static boolean shouldEscalate(SourceStatus currentStatus, int consecutiveFailures, int failureThreshold) {
        return breachesThreshold(consecutiveFailures, failureThreshold)
                && SourceStateMachine.canApply(currentStatus, SourceStateMachine.Action.ESCALATE_TO_ERROR);
    }
}
