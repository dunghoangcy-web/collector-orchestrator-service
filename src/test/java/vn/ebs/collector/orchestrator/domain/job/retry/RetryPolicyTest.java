package vn.ebs.collector.orchestrator.domain.job.retry;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class RetryPolicyTest {

    private static final RetryClassifier CLASSIFIER = new NewsRetryClassifier();
    private static final RetryBackoff BACKOFF = new RetryBackoff(Duration.ofSeconds(30), Duration.ofSeconds(900));

    @ParameterizedTest(name = "{0}")
    @MethodSource("truthTable")
    void decideMatchesTheTruthTable(String label, FailureContext ctx, RetryDecision expected) {
        assertThat(RetryPolicy.decide(ctx, CLASSIFIER, BACKOFF)).isEqualTo(expected);
    }

    /**
     * Full 16-code {@code CrawlerErrorCode} truth table plus the 4 non-CrawlerErrorCode inputs
     * {@code decide} must also handle (null, PUBLISH_CONTRACT_REJECTED, the watchdog's synthetic
     * ATTEMPT_TIMED_OUT, and an unrecognized code), crossed with every producerRetryable/
     * requestCarriedCursor combination that changes the outcome for STALE_LOCAL_STATE
     * (INVALID_EXECUTION, PROFILE_VERSION_MISMATCH) and PRODUCER_DECIDES (INTERNAL_ERROR).
     */
    static Stream<Arguments> truthTable() {
        List<Arguments> rows = new ArrayList<>();

        // Non-CrawlerErrorCode inputs intercepted before (or never reaching) classification.
        rows.add(row("null errorCode -> MISSING_ERROR_CONTRACT", null, null, false,
                giveUp(GiveUpReason.MISSING_ERROR_CONTRACT)));
        rows.add(row("PUBLISH_CONTRACT_REJECTED -> CONTRACT_REJECTED", "PUBLISH_CONTRACT_REJECTED", null, false,
                giveUp(GiveUpReason.CONTRACT_REJECTED)));
        rows.add(row("unrecognized code fails closed -> NON_RETRYABLE_ERROR", "SOME_MADE_UP_CODE_NOT_IN_TABLE",
                null, false, giveUp(GiveUpReason.NON_RETRYABLE_ERROR)));
        rows.add(row("ATTEMPT_TIMED_OUT (watchdog synthetic) -> Retry", "ATTEMPT_TIMED_OUT", null, false,
                retry(Set.of())));

        // NEVER_RETRY CrawlerErrorCode values: outcome fixed regardless of producer/cursor flags.
        for (String code : List.of("PROFILE_NOT_FOUND", "ROBOTS_BLOCKED", "DOMAIN_NOT_ALLOWED", "ACCESS_RESTRICTED",
                "DISCOVERY_EMPTY", "EXTRACTION_FAILED", "LOW_CONTENT_QUALITY", "STRUCTURE_DRIFT", "CANCELLED")) {
            rows.add(row(code + " -> NON_RETRYABLE_ERROR", code, null, false, giveUp(GiveUpReason.NON_RETRYABLE_ERROR)));
        }

        // ALWAYS_RETRY CrawlerErrorCode values: outcome fixed regardless of producer/cursor flags.
        for (String code : List.of("NAVIGATION_TIMEOUT", "ANTI_BOT", "OBJECT_STORAGE_UNAVAILABLE",
                "OUTPUT_UNAVAILABLE")) {
            rows.add(row(code + " -> Retry(no repairs)", code, null, false, retry(Set.of())));
        }

        // PRODUCER_DECIDES (INTERNAL_ERROR): outcome hinges entirely on producerRetryable.
        rows.add(row("INTERNAL_ERROR producerRetryable=null -> MISSING_ERROR_CONTRACT", "INTERNAL_ERROR",
                null, false, giveUp(GiveUpReason.MISSING_ERROR_CONTRACT)));
        rows.add(row("INTERNAL_ERROR producerRetryable=false -> NON_RETRYABLE_ERROR", "INTERNAL_ERROR",
                false, false, giveUp(GiveUpReason.NON_RETRYABLE_ERROR)));
        rows.add(row("INTERNAL_ERROR producerRetryable=true -> Retry(no repairs)", "INTERNAL_ERROR",
                true, false, retry(Set.of())));
        rows.add(row("INTERNAL_ERROR producerRetryable=true, cursor carried -> Retry (cursor irrelevant here)",
                "INTERNAL_ERROR", true, true, retry(Set.of())));

        // STALE_LOCAL_STATE (INVALID_EXECUTION, PROFILE_VERSION_MISMATCH): full 3x2 grid.
        for (String code : List.of("INVALID_EXECUTION", "PROFILE_VERSION_MISMATCH")) {
            rows.add(row(code + " producerRetryable=true, cursor=false -> Retry (lease-busy)",
                    code, true, false, retry(Set.of())));
            rows.add(row(code + " producerRetryable=true, cursor=true -> Retry (lease-busy wins over cursor repair)",
                    code, true, true, retry(Set.of())));
            rows.add(row(code + " producerRetryable=false, cursor=true -> Retry(CLEAR_SOURCE_CURSOR)",
                    code, false, true, retry(Set.of(RepairAction.CLEAR_SOURCE_CURSOR))));
            rows.add(row(code + " producerRetryable=false, cursor=false -> NON_RETRYABLE_ERROR",
                    code, false, false, giveUp(GiveUpReason.NON_RETRYABLE_ERROR)));
            rows.add(row(code + " producerRetryable=null, cursor=true -> Retry(CLEAR_SOURCE_CURSOR)",
                    code, null, true, retry(Set.of(RepairAction.CLEAR_SOURCE_CURSOR))));
            rows.add(row(code + " producerRetryable=null, cursor=false -> NON_RETRYABLE_ERROR",
                    code, null, false, giveUp(GiveUpReason.NON_RETRYABLE_ERROR)));
        }

        return rows.stream();
    }

    @Test
    void classificationWinsBeforeBudgetIsChecked() {
        // NEVER_RETRY at attemptNo=1 of maxAttempts=3 (budget far from exhausted) must still give up
        // for the classification reason, never RETRY_BUDGET_EXHAUSTED.
        FailureContext ctx = new FailureContext("PROFILE_NOT_FOUND", null, null, false, 1, 3);
        RetryDecision decision = RetryPolicy.decide(ctx, CLASSIFIER, BACKOFF);
        assertThat(decision).isEqualTo(new RetryDecision.GiveUp(GiveUpReason.NON_RETRYABLE_ERROR));
    }

    @Test
    void retryBudgetExhaustedOnceAttemptReachesMax() {
        FailureContext ctx = new FailureContext("NAVIGATION_TIMEOUT", null, null, false, 3, 3);
        RetryDecision decision = RetryPolicy.decide(ctx, CLASSIFIER, BACKOFF);
        assertThat(decision).isEqualTo(new RetryDecision.GiveUp(GiveUpReason.RETRY_BUDGET_EXHAUSTED));
    }

    @Test
    void backoffForIsMonotonicThenCappedAcrossAttempts() {
        assertThat(RetryPolicy.backoffFor(1, null, BACKOFF)).isEqualTo(Duration.ofSeconds(30));
        assertThat(RetryPolicy.backoffFor(2, null, BACKOFF)).isEqualTo(Duration.ofSeconds(60));
        assertThat(RetryPolicy.backoffFor(3, null, BACKOFF)).isEqualTo(Duration.ofSeconds(120));
        assertThat(RetryPolicy.backoffFor(4, null, BACKOFF)).isEqualTo(Duration.ofSeconds(240));
        assertThat(RetryPolicy.backoffFor(5, null, BACKOFF)).isEqualTo(Duration.ofSeconds(480));
        // 30 * 2^5 = 960s would exceed max=900s, so it is capped.
        assertThat(RetryPolicy.backoffFor(6, null, BACKOFF)).isEqualTo(Duration.ofSeconds(900));
    }

    @Test
    void backoffForTreatsRetryAfterAsAFloorNotACeiling() {
        // attempt 1 computed = 30s; retryAfterSeconds=120 must win because retry_after is a floor.
        assertThat(RetryPolicy.backoffFor(1, 120, BACKOFF)).isEqualTo(Duration.ofSeconds(120));
        // attempt 4 computed = 240s; retryAfterSeconds=30 must lose to the larger computed value.
        assertThat(RetryPolicy.backoffFor(4, 30, BACKOFF)).isEqualTo(Duration.ofSeconds(240));
    }

    private static Arguments row(String label, String errorCode, Boolean producerRetryable,
                                  boolean requestCarriedCursor, RetryDecision expected) {
        FailureContext ctx = new FailureContext(errorCode, producerRetryable, null, requestCarriedCursor, 1, 3);
        return Arguments.of(label, ctx, expected);
    }

    private static RetryDecision.GiveUp giveUp(GiveUpReason reason) {
        return new RetryDecision.GiveUp(reason);
    }

    private static RetryDecision.Retry retry(Set<RepairAction> repairs) {
        return new RetryDecision.Retry(RetryPolicy.backoffFor(1, null, BACKOFF), repairs);
    }
}
