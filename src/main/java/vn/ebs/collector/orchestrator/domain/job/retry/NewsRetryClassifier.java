package vn.ebs.collector.orchestrator.domain.job.retry;

import vn.ebs.collector.orchestrator.domain.contract.news.CrawlerErrorCode;

import java.util.Map;

/**
 * Classifies crawler-service (NEWS route) error codes into a {@link RetryClass}, based directly on
 * crawler-service's own {@code retryable}/{@code retry_after} semantics for each
 * {@link CrawlerErrorCode} (see phase-03 design doc, "Bảng phân loại đầy đủ 16 CrawlerErrorCode").
 * Any code this table does not recognize — including future/unknown values — fails closed to
 * {@link RetryClass#NEVER_RETRY} so an unanticipated error code can never loop forever.
 */
public final class NewsRetryClassifier implements RetryClassifier {

    /** Synthetic, route-neutral code minted by the stuck-attempt watchdog — not a real {@link CrawlerErrorCode}. */
    public static final String ATTEMPT_TIMED_OUT = "ATTEMPT_TIMED_OUT";

    private static final Map<String, RetryClass> CLASSIFICATION = Map.ofEntries(
            Map.entry(CrawlerErrorCode.INVALID_EXECUTION.name(), RetryClass.STALE_LOCAL_STATE),
            Map.entry(CrawlerErrorCode.PROFILE_NOT_FOUND.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.PROFILE_VERSION_MISMATCH.name(), RetryClass.STALE_LOCAL_STATE),
            Map.entry(CrawlerErrorCode.ROBOTS_BLOCKED.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.DOMAIN_NOT_ALLOWED.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.NAVIGATION_TIMEOUT.name(), RetryClass.ALWAYS_RETRY),
            Map.entry(CrawlerErrorCode.ACCESS_RESTRICTED.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.ANTI_BOT.name(), RetryClass.ALWAYS_RETRY),
            Map.entry(CrawlerErrorCode.DISCOVERY_EMPTY.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.EXTRACTION_FAILED.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.LOW_CONTENT_QUALITY.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.STRUCTURE_DRIFT.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.OBJECT_STORAGE_UNAVAILABLE.name(), RetryClass.ALWAYS_RETRY),
            Map.entry(CrawlerErrorCode.OUTPUT_UNAVAILABLE.name(), RetryClass.ALWAYS_RETRY),
            Map.entry(CrawlerErrorCode.CANCELLED.name(), RetryClass.NEVER_RETRY),
            Map.entry(CrawlerErrorCode.INTERNAL_ERROR.name(), RetryClass.PRODUCER_DECIDES),
            Map.entry(ATTEMPT_TIMED_OUT, RetryClass.ALWAYS_RETRY)
    );

    @Override
    public RetryClass classify(String errorCode) {
        if (errorCode == null) {
            return RetryClass.NEVER_RETRY;
        }
        return CLASSIFICATION.getOrDefault(errorCode, RetryClass.NEVER_RETRY);
    }
}
