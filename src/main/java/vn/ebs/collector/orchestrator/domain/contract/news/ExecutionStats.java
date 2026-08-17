package vn.ebs.collector.orchestrator.domain.contract.news;

public record ExecutionStats(
        int discovered,
        int crawled,
        int published,
        int duplicate,
        int failed,
        long durationMs
) {
}
