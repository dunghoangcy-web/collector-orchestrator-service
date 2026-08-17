package vn.ebs.collector.orchestrator.application.source;

import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.util.List;

public record CreateSourceCommand(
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
    public CreateSourceCommand(String name, SourceType sourceType, String baseUrl, List<String> allowedDomains,
                               CrawlMethod crawlMethod, Boolean respectRobotsTxt, Boolean allowHeuristicFallback,
                               String objective, Integer defaultPriority, Integer defaultMaxItems) {
        this(name, sourceType, baseUrl, allowedDomains, crawlMethod, respectRobotsTxt,
                allowHeuristicFallback, objective, defaultPriority, defaultMaxItems, null);
    }
}
