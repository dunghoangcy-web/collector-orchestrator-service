package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;

import java.time.Instant;
import java.util.UUID;

public record JobDeadLetterResponse(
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
        DeadLetterStatus status,
        UUID redrivenJobId,
        String resolvedBy,
        String resolvedNote,
        Instant resolvedAt,
        Instant createdAt,
        Instant updatedAt
) {
    public static JobDeadLetterResponse from(JobDeadLetter entry) {
        return new JobDeadLetterResponse(
                entry.id(), entry.jobId(), entry.sourceId(), entry.route(), entry.reasonCode(),
                entry.errorCode(), entry.errorMessage(), entry.attempts(), entry.lastExecutionId(),
                entry.correlationId(), entry.status(), entry.redrivenJobId(), entry.resolvedBy(),
                entry.resolvedNote(), entry.resolvedAt(), entry.createdAt(), entry.updatedAt());
    }
}
