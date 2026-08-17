package vn.ebs.collector.orchestrator.api.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record TriggerCrawlJobRequest(
        @NotEmpty @Size(max = 50) List<@NotNull UUID> sourceIds,
        CrawlJobMode mode,
        @Min(1) @Max(2000) Integer maxItems,
        @Min(1) @Max(10) Integer priority,
        Instant windowStart,
        Instant windowEnd,
        @Min(1) Integer deadlineSeconds,
        String requestedBy
) {
}
