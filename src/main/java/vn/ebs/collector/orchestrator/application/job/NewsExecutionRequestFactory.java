package vn.ebs.collector.orchestrator.application.job;

import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionMode;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionRequest;
import vn.ebs.collector.orchestrator.domain.contract.news.SourceSnapshot;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.source.Source;

import java.time.Instant;
import java.util.UUID;

@Component
public class NewsExecutionRequestFactory {

    public NewsExecutionRequest build(CrawlJob job, Source source, SiteProfileCatalog.ActiveSiteProfile profile,
                                       UUID executionId, UUID commandId, String cursor, Instant deadline) {
        return build(job,source,profile,executionId,commandId,cursor,deadline,null);
    }

    public NewsExecutionRequest build(CrawlJob job, Source source, SiteProfileCatalog.ActiveSiteProfile profile,
                                       UUID executionId, UUID commandId, String cursor, Instant deadline,
                                       UUID accessLeaseId) {
        SourceSnapshot snapshot = new SourceSnapshot(
                source.id(), source.baseUrl(), source.allowedDomains(),
                source.respectRobotsTxt(), source.allowHeuristicFallback());
        return new NewsExecutionRequest(
                commandId,
                executionId,
                job.jobId(),
                job.correlationId(),
                snapshot,
                profile.id(),
                profile.version(),
                mapMode(job.mode()),
                job.maxItems() != null ? job.maxItems() : source.defaultMaxItems(),
                job.windowStart(),
                job.windowEnd(),
                cursor,
                deadline,
                job.priority(),accessLeaseId);
    }

    private ExecutionMode mapMode(CrawlJobMode mode) {
        return switch (mode) {
            case INCREMENTAL -> ExecutionMode.INCREMENTAL;
            case BACKFILL -> ExecutionMode.BACKFILL;
            case PROFILE_VALIDATION -> ExecutionMode.PROFILE_VALIDATION;
            case DETAIL -> throw new IllegalStateException("DETAIL mode không hợp lệ cho route NEWS");
        };
    }
}
