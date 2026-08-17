package vn.ebs.collector.orchestrator.domain.job.retry;

import java.time.Duration;

/** Exponential-backoff parameters: {@code base} doubles per attempt, capped at {@code max}. */
public record RetryBackoff(Duration base, Duration max) {
}
