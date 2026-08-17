package vn.ebs.collector.orchestrator.domain.job;

public enum CrawlJobStatus {
    QUEUED,
    DISPATCHED,
    RUNNING,
    COMPLETED,
    PARTIAL_SUCCESS,
    FAILED,
    CANCELLED,
    DEAD_LETTERED
}
