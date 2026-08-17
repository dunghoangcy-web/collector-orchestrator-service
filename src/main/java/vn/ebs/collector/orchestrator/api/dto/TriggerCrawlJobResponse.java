package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.application.job.TriggerResult;
import vn.ebs.collector.orchestrator.application.job.TriggeredJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;

import java.util.List;
import java.util.UUID;

public record TriggerCrawlJobResponse(UUID operationId, List<TriggeredJobResponse> jobs) {

    public static TriggerCrawlJobResponse from(TriggerResult result) {
        return new TriggerCrawlJobResponse(
                result.operationId(),
                result.jobs().stream().map(TriggeredJobResponse::from).toList());
    }

    public record TriggeredJobResponse(UUID jobId, UUID sourceId, CrawlJobStatus status) {
        static TriggeredJobResponse from(TriggeredJob job) {
            return new TriggeredJobResponse(job.jobId(), job.sourceId(), job.status());
        }
    }
}
