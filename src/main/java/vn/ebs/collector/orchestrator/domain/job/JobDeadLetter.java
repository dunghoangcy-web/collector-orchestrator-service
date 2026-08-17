package vn.ebs.collector.orchestrator.domain.job;

import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;

import java.time.Instant;
import java.util.UUID;

/** One row in the dead-letter triage queue: a job that stopped retrying and needs operator action. */
public record JobDeadLetter(
        UUID id,
        UUID jobId,
        UUID sourceId,
        CollectorRoute route,
        GiveUpReason reasonCode,
        String errorCode,
        String errorMessage,
        int attempts,
        UUID lastExecutionId,
        String correlationId,
        String lastSummaryJson,
        DeadLetterStatus status,
        UUID redrivenJobId,
        String resolvedBy,
        String resolvedNote,
        Instant resolvedAt,
        Instant createdAt,
        Instant updatedAt
) {
}
