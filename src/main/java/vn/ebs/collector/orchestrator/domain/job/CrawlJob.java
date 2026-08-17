package vn.ebs.collector.orchestrator.domain.job;

import java.time.Instant;
import java.util.UUID;

public record CrawlJob(
        UUID jobId,
        UUID sourceId,
        CrawlJobType jobType,
        CollectorRoute route,
        CrawlJobMode mode,
        CrawlJobStatus status,
        int priority,
        Integer maxItems,
        Instant windowStart,
        Instant windowEnd,
        int deadlineSeconds,
        String correlationId,
        String requestedBy,
        int attemptCount,
        int maxAttempts,
        int deferCount,
        Instant availableAt,
        int itemsDiscovered,
        int itemsCrawled,
        int itemsPublished,
        int itemsDuplicate,
        int itemsFailed,
        String lastErrorCode,
        String lastErrorMessage,
        Instant queuedAt,
        Instant startedAt,
        Instant finishedAt,
        Instant createdAt,
        Instant updatedAt
) {
    public boolean isTerminal() {
        return switch (status) {
            case COMPLETED, PARTIAL_SUCCESS, FAILED, CANCELLED, DEAD_LETTERED -> true;
            default -> false;
        };
    }
}
