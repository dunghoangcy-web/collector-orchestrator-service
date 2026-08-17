package vn.ebs.collector.orchestrator.domain.job;

/**
 * Triage state of a {@link JobDeadLetter} row. Names must exactly match the {@code status} CHECK
 * constraint values in {@code V3__job_retry_dead_letter.sql}.
 */
public enum DeadLetterStatus {
    OPEN,
    REDRIVEN,
    DISMISSED
}
