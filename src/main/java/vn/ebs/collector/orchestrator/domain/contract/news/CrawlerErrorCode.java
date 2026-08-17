package vn.ebs.collector.orchestrator.domain.contract.news;

/** Mirrors contracts/json-schema/news-execution-summary.schema.json#/$defs/CrawlerErrorCode. */
public enum CrawlerErrorCode {
    INVALID_EXECUTION,
    PROFILE_NOT_FOUND,
    PROFILE_VERSION_MISMATCH,
    ROBOTS_BLOCKED,
    DOMAIN_NOT_ALLOWED,
    NAVIGATION_TIMEOUT,
    ACCESS_RESTRICTED,
    ANTI_BOT,
    DISCOVERY_EMPTY,
    EXTRACTION_FAILED,
    LOW_CONTENT_QUALITY,
    STRUCTURE_DRIFT,
    OBJECT_STORAGE_UNAVAILABLE,
    OUTPUT_UNAVAILABLE,
    CANCELLED,
    INTERNAL_ERROR
}
