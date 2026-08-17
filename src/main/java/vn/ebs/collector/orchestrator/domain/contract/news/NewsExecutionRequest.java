package vn.ebs.collector.orchestrator.domain.contract.news;

import java.time.Instant;
import java.util.UUID;

/** Mirrors contracts/json-schema/news-execution-request.schema.json (additionalProperties:false). */
public record NewsExecutionRequest(
        UUID commandId,
        UUID executionId,
        UUID jobId,
        String correlationId,
        SourceSnapshot source,
        UUID siteProfileId,
        int siteProfileVersion,
        ExecutionMode mode,
        int maxItems,
        Instant windowStart,
        Instant windowEnd,
        String cursor,
        Instant deadline,
        int priority,
        UUID accessLeaseId
) {
    public NewsExecutionRequest(UUID commandId, UUID executionId, UUID jobId, String correlationId,
                                SourceSnapshot source, UUID siteProfileId, int siteProfileVersion,
                                ExecutionMode mode, int maxItems, Instant windowStart, Instant windowEnd,
                                String cursor, Instant deadline, int priority) {
        this(commandId,executionId,jobId,correlationId,source,siteProfileId,siteProfileVersion,
                mode,maxItems,windowStart,windowEnd,cursor,deadline,priority,null);
    }
}
