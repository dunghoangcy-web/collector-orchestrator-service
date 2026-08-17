package vn.ebs.collector.orchestrator.domain.source;

import java.time.Instant;
import java.util.UUID;

public record SourceStatusHistory(
        UUID id,
        UUID sourceId,
        SourceStatus fromStatus,
        SourceStatus toStatus,
        StatusChangeReason reason,
        String actor,
        String note,
        Instant createdAt
) {
}
