package vn.ebs.collector.orchestrator.domain.contract.news;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Mirrors contracts/json-schema/news-execution-summary.schema.json. Consumer side (from crawler-service). */
public record NewsExecutionSummary(
        UUID executionId,
        UUID jobId,
        UUID sourceId,
        String correlationId,
        ExecutionStatus status,
        UUID siteProfileId,
        int siteProfileVersion,
        ExecutionStats stats,
        String nextCursor,
        List<String> warnings,
        ExecutionError error,
        Instant completedAt,
        String crawlerVersion
) {
}
