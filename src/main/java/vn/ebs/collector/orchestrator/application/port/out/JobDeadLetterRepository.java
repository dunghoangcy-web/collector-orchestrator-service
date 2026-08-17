package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface JobDeadLetterRepository {

    /** Idempotent open keyed by the {@code UNIQUE(job_id)} constraint: inserts {@code entry} if no
     *  row exists yet for its {@code jobId}, otherwise leaves the existing row untouched. Either way
     *  returns the row now on record for that job, so this is safe to call from both the completion
     *  listener and the watchdog without coordinating who "wins". */
    JobDeadLetter open(JobDeadLetter entry);

    Optional<JobDeadLetter> findById(UUID id);

    /** @param status null lists every status */
    List<JobDeadLetter> list(DeadLetterStatus status, int limit, int offset);

    /** @throws IllegalStateException if no OPEN row exists with this id — the caller (a later
     *  application-layer stage) is expected to translate that into the proper 404/409 response. */
    JobDeadLetter markRedriven(UUID id, UUID redrivenJobId, String resolvedBy, String resolvedNote, Instant resolvedAt);

    /** @throws IllegalStateException if no OPEN row exists with this id — the caller (a later
     *  application-layer stage) is expected to translate that into the proper 404/409 response. */
    JobDeadLetter markDismissed(UUID id, String resolvedBy, String resolvedNote, Instant resolvedAt);
}
