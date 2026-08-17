package vn.ebs.collector.orchestrator.application.source;

import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.util.List;

/** Every field is optional; null means "keep the current value" (Phase 2 plan D5). */
public record UpdateSourceCommand(
        String name,
        SourceType sourceType,
        String baseUrl,
        List<String> allowedDomains,
        CrawlMethod crawlMethod,
        Boolean respectRobotsTxt,
        Boolean allowHeuristicFallback,
        String objective,
        Integer defaultPriority,
        Integer defaultMaxItems,
        Integer failureThreshold
) {
    public Source mergeInto(Source current) {
        return new Source(
                current.id(),
                name != null ? name : current.name(),
                sourceType != null ? sourceType : current.sourceType(),
                baseUrl != null ? baseUrl : current.baseUrl(),
                allowedDomains != null ? allowedDomains : current.allowedDomains(),
                current.status(),
                crawlMethod != null ? crawlMethod : current.crawlMethod(),
                respectRobotsTxt != null ? respectRobotsTxt : current.respectRobotsTxt(),
                allowHeuristicFallback != null ? allowHeuristicFallback : current.allowHeuristicFallback(),
                objective != null ? objective : current.objective(),
                defaultPriority != null ? defaultPriority : current.defaultPriority(),
                defaultMaxItems != null ? defaultMaxItems : current.defaultMaxItems(),
                current.consecutiveJobFailures(),
                failureThreshold != null ? failureThreshold : current.failureThreshold(),
                current.createdAt(),
                current.updatedAt());
    }
}
