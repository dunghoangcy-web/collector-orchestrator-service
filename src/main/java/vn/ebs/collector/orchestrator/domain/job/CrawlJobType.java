package vn.ebs.collector.orchestrator.domain.job;

public enum CrawlJobType {
    MANUAL,
    SCHEDULED,
    RETRY,
    BACKFILL,
    PROFILE_VALIDATION,
    KEYWORD_DISCOVERY
}
