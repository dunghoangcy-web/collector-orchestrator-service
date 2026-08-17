package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobAttemptRepository {

    void insert(JobAttempt attempt);

    Optional<JobAttempt> findByExecutionId(UUID executionId);

    List<JobAttempt> findByJobId(UUID jobId);

    void applySummary(UUID executionId, AttemptStatus status, String summaryJson, String nextCursor,
                       String errorCode, String errorMessage, Boolean retryable, Integer retryAfterSeconds,
                       String observedCollectorVersion, Instant completedAt);

    /** Atomically claims exactly one attempt whose status is DISPATCHED/RUNNING and whose deadline
     *  is more than {@code graceSeconds} in the past, marking it TIMED_OUT. One row at a time (not a
     *  batch) so the caller can advance the owning crawl_job in the very same transaction — never
     *  leaving an orphaned attempt if a single row's follow-up processing fails partway through. */
    Optional<JobAttempt> claimOneTimedOut(long graceSeconds);
}
