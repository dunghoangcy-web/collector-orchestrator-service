package vn.ebs.collector.orchestrator.domain.contract.news;

import java.util.List;
import java.util.UUID;

/** Mirrors contracts/json-schema/news-execution-request.schema.json#/$defs/SourceSnapshot exactly. */
public record SourceSnapshot(
        UUID sourceId,
        String baseUrl,
        List<String> allowedDomains,
        boolean respectRobotsTxt,
        boolean allowHeuristicFallback
) {
}
