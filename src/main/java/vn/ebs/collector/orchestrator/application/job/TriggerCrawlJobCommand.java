package vn.ebs.collector.orchestrator.application.job;

import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record TriggerCrawlJobCommand(
        List<UUID> sourceIds,
        CrawlJobMode mode,
        Integer maxItems,
        Integer priority,
        Instant windowStart,
        Instant windowEnd,
        Integer deadlineSeconds,
        String requestedBy,
        String correlationId,
        String idempotencyKey
) {
}
