package vn.ebs.collector.orchestrator.api.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.util.List;

/** Every field is optional; null means "keep the current value" (Phase 2 plan D5). */
public record UpdateSourceRequest(
        @Size(min = 1) String name,
        SourceType sourceType,
        @Size(min = 1) String baseUrl,
        List<@NotBlank String> allowedDomains,
        CrawlMethod crawlMethod,
        Boolean respectRobotsTxt,
        Boolean allowHeuristicFallback,
        String objective,
        @Min(1) @Max(10) Integer defaultPriority,
        @Min(1) @Max(2000) Integer defaultMaxItems,
        @Min(1) @Max(100) Integer failureThreshold
) {
}
