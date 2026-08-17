package vn.ebs.collector.orchestrator.domain.job;

/**
 * Why an inbound Kafka event could not be applied to any attempt/job. Names must exactly match the
 * {@code reason_code} CHECK constraint values in {@code V3__job_retry_dead_letter.sql}.
 */
public enum RejectedEventReason {
    UNPARSEABLE_PAYLOAD,
    UNKNOWN_EXECUTION,
    STALE_ATTEMPT,
    NON_TERMINAL_STATUS
}
