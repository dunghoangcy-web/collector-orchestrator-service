package vn.ebs.collector.orchestrator.api.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.util.List;

public record CreateSourceRequest(
        @NotBlank String name,
        @NotNull SourceType sourceType,
        @NotBlank String baseUrl,
        @NotEmpty List<@NotBlank String> allowedDomains,
        CrawlMethod crawlMethod,
        Boolean respectRobotsTxt,
        Boolean allowHeuristicFallback,
        String objective,
        @Min(1) @Max(10) Integer defaultPriority,
        @Min(1) @Max(2000) Integer defaultMaxItems,
        @Min(1) @Max(100) Integer failureThreshold
) {
}
