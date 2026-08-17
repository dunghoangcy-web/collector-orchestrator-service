package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record SourceResponse(
        UUID id,
        String name,
        SourceType sourceType,
        String baseUrl,
        List<String> allowedDomains,
        SourceStatus status,
        CrawlMethod crawlMethod,
        boolean respectRobotsTxt,
        boolean allowHeuristicFallback,
        String objective,
        int defaultPriority,
        int defaultMaxItems,
        int consecutiveJobFailures,
        int failureThreshold,
        Instant createdAt,
        Instant updatedAt
) {
    public static SourceResponse from(Source source) {
        return new SourceResponse(
                source.id(), source.name(), source.sourceType(), source.baseUrl(), source.allowedDomains(),
                source.status(), source.crawlMethod(), source.respectRobotsTxt(), source.allowHeuristicFallback(),
                source.objective(), source.defaultPriority(), source.defaultMaxItems(),
                source.consecutiveJobFailures(), source.failureThreshold(),
                source.createdAt(), source.updatedAt());
    }
}
