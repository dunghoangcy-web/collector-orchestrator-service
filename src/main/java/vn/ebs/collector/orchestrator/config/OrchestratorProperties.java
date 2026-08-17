package vn.ebs.collector.orchestrator.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ebs.collector")
public record OrchestratorProperties(
        String newsRequestTopic,
        String newsCompletedTopic,
        String newsDlqTopic,
        String crawlerBaseUrl,
        int dispatchBatchSize,
        long dispatchPollDelayMs,
        int outboxBatchSize,
        long outboxIdlePollDelayMs,
        int defaultDeadlineSeconds,
        int defaultMaxAttempts,
        long retryBackoffBaseSeconds,
        long retryBackoffMaxSeconds,
        int dispatchDeferMaxCount,
        long watchdogPollDelayMs,
        long watchdogGraceSeconds,
        long orphanSweepPollDelayMs
) {
}
