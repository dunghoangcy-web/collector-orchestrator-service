package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.application.source.SourceReadinessService;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;

import java.time.Instant;
import java.util.List;

public record SourceReadinessResponse(boolean ready, CollectorRoute route, Instant checkedAt, List<Check> checks) {
    public static SourceReadinessResponse from(SourceReadinessService.Result result) {
        return new SourceReadinessResponse(result.ready(), result.route(), result.checkedAt(),
                result.checks().stream().map(value -> new Check(
                        value.code(), value.passed() ? "PASSED" : "BLOCKED", value.message())).toList());
    }

    public record Check(String code, String status, String message) {}
}
