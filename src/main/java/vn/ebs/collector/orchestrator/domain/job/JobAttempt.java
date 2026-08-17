package vn.ebs.collector.orchestrator.domain.job;

import java.time.Instant;
import java.util.UUID;

public record JobAttempt(
        UUID executionId,
        UUID jobId,
        int attemptNo,
        UUID commandId,
        CollectorRoute route,
        UUID siteProfileId,
        Integer siteProfileVersion,
        String correlationId,
        String requestJson,
        AttemptStatus status,
        String summaryJson,
        String nextCursor,
        String errorCode,
        String errorMessage,
        Boolean retryable,
        Integer retryAfterSeconds,
        String observedCollectorVersion,
        Instant deadlineAt,
        Instant dispatchedAt,
        Instant completedAt,
        Instant createdAt
) {
}
