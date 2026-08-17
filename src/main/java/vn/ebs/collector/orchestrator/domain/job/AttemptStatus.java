package vn.ebs.collector.orchestrator.domain.job;

public enum AttemptStatus {
    DISPATCHED,
    RUNNING,
    SUCCEEDED,
    PARTIAL,
    FAILED,
    CANCELLED,
    TIMED_OUT
}
