package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceStatusHistory;
import vn.ebs.collector.orchestrator.domain.source.StatusChangeReason;

import java.time.Instant;
import java.util.UUID;

public record SourceStatusHistoryResponse(
        UUID id,
        UUID sourceId,
        SourceStatus fromStatus,
        SourceStatus toStatus,
        StatusChangeReason reason,
        String actor,
        String note,
        Instant createdAt
) {
    public static SourceStatusHistoryResponse from(SourceStatusHistory entry) {
        return new SourceStatusHistoryResponse(entry.id(), entry.sourceId(), entry.fromStatus(), entry.toStatus(),
                entry.reason(), entry.actor(), entry.note(), entry.createdAt());
    }
}
