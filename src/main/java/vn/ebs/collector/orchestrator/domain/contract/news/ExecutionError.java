package vn.ebs.collector.orchestrator.domain.contract.news;

public record ExecutionError(
        CrawlerErrorCode code,
        String message,
        boolean retryable,
        Integer retryAfterSeconds
) {
}
