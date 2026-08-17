package vn.ebs.collector.orchestrator.domain.job;

public record ExecutionOutcome(
        int discovered,
        int crawled,
        int published,
        int duplicate,
        int failed
) {
    public static ExecutionOutcome zero() {
        return new ExecutionOutcome(0, 0, 0, 0, 0);
    }
}
