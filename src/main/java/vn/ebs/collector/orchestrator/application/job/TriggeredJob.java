package vn.ebs.collector.orchestrator.application.job;

import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;

import java.util.UUID;

public record TriggeredJob(UUID jobId, UUID sourceId, CrawlJobStatus status) {
}
