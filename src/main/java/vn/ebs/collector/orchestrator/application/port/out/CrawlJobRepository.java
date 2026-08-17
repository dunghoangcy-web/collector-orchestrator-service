package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface CrawlJobRepository {

    CrawlJob insert(CrawlJob job);

    Optional<CrawlJob> findById(UUID jobId);

    /** Atomically claims QUEUED-and-due jobs and marks them DISPATCHED, ordered by priority then age. */
    List<CrawlJob> claimForDispatch(int limit);

    /** No site profile / no I/O attempt was made; push the job back for another dispatch tick.
     *  Also increments defer_count so a permanently non-dispatchable job can eventually be
     *  detected and dead-lettered instead of re-queuing forever.
     *  @return the updated job, so callers can inspect the new defer_count against a threshold —
     *  the give-up decision itself is made by a caller in a later stage, this method just does
     *  the data update. */
    Optional<CrawlJob> deferAfterDispatchFailure(UUID jobId, String errorCode, String errorMessage, Duration retryDelay);

    void markAttemptDispatched(UUID jobId, int attemptNo, Instant startedAt);

    /** @return the updated job, so callers can read its (authoritative) sourceId — never trust
     *  a collector-supplied source_id for decisions that affect our own state machine. */
    Optional<CrawlJob> applyAttemptOutcome(UUID jobId, CrawlJobStatus newStatus, ExecutionOutcome delta,
                                           String errorCode, String errorMessage, boolean terminal, Instant occurredAt);

    List<CrawlJob> listBySource(UUID sourceId, int limit, int offset);

    /** Re-queues a DISPATCHED/RUNNING job for another attempt after retryDelay. Empty if the job is
     *  no longer in a re-queueable state (already resolved by a concurrent path). Does not touch
     *  item counters — those only change on a terminal outcome. */
    Optional<CrawlJob> requeueForRetry(UUID jobId, String errorCode, String errorMessage, Duration retryDelay);

    /** Best-effort cancel — only from QUEUED/DISPATCHED/RUNNING. Cannot reach into crawler-service
     *  to stop an execution already in flight there. */
    Optional<CrawlJob> cancel(UUID jobId, String note, Instant occurredAt);

    /** Finds crawl_job rows stuck in DISPATCHED with no corresponding DISPATCHED/RUNNING job_attempt
     *  row — the orchestrator crashed between claiming the job and inserting its attempt row. The
     *  only state in the system with no natural recovery path if it ever occurs. */
    List<CrawlJob> findOrphanedDispatches(Duration olderThan);
}
