package vn.ebs.collector.orchestrator.domain.job;

/**
 * Superset of every route-specific mode enum (NEWS' ExecutionMode has no DETAIL,
 * Facebook's CrawlMode has no PROFILE_VALIDATION) so one job row works for any route.
 */
public enum CrawlJobMode {
    INCREMENTAL,
    BACKFILL,
    DETAIL,
    PROFILE_VALIDATION
}
