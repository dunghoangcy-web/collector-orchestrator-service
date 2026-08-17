package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;

import java.time.Instant;
import java.util.UUID;

public record JobAttemptResponse(
        UUID executionId,
        int attemptNo,
        UUID commandId,
        CollectorRoute route,
        UUID siteProfileId,
        Integer siteProfileVersion,
        AttemptStatus status,
        String nextCursor,
        String errorCode,
        String errorMessage,
        Boolean retryable,
        String observedCollectorVersion,
        Instant dispatchedAt,
        Instant completedAt
) {
    public static JobAttemptResponse from(JobAttempt attempt) {
        return new JobAttemptResponse(
                attempt.executionId(), attempt.attemptNo(), attempt.commandId(), attempt.route(),
                attempt.siteProfileId(), attempt.siteProfileVersion(), attempt.status(),
                attempt.nextCursor(), attempt.errorCode(), attempt.errorMessage(), attempt.retryable(),
                attempt.observedCollectorVersion(), attempt.dispatchedAt(), attempt.completedAt());
    }
}
