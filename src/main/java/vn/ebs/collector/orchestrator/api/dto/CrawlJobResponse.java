package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record CrawlJobResponse(
        UUID jobId,
        UUID sourceId,
        CrawlJobType jobType,
        CollectorRoute route,
        CrawlJobMode mode,
        CrawlJobStatus status,
        int priority,
        Integer maxItems,
        String correlationId,
        int attemptCount,
        int maxAttempts,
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
        List<JobAttemptResponse> attempts
) {
    public static CrawlJobResponse from(CrawlJob job, List<JobAttempt> attempts) {
        return new CrawlJobResponse(
                job.jobId(), job.sourceId(), job.jobType(), job.route(), job.mode(), job.status(),
                job.priority(), job.maxItems(), job.correlationId(), job.attemptCount(), job.maxAttempts(),
                job.itemsDiscovered(), job.itemsCrawled(), job.itemsPublished(), job.itemsDuplicate(),
                job.itemsFailed(), job.lastErrorCode(), job.lastErrorMessage(),
                job.queuedAt(), job.startedAt(), job.finishedAt(),
                attempts.stream().map(JobAttemptResponse::from).toList());
    }
}
