package vn.ebs.collector.orchestrator.domain.source;

import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record Source(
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
    public boolean isFacebookHost() {
        String host;
        try {
            host = URI.create(baseUrl).getHost();
        } catch (IllegalArgumentException e) {
            return false;
        }
        if (host == null) {
            return false;
        }
        host = host.toLowerCase();
        return host.equals("facebook.com") || host.endsWith(".facebook.com");
    }
}
