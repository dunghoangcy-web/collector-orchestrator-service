package vn.ebs.collector.orchestrator.api.dto;

import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.time.Instant;
import java.util.UUID;

public record SourceCursorResponse(
        UUID sourceId,
        String targetId,
        String cursorValue,
        Integer profileVersion,
        Instant updatedAt
) {
    public static SourceCursorResponse from(SourceCursor cursor) {
        return new SourceCursorResponse(cursor.sourceId(), cursor.targetId(), cursor.cursorValue(),
                cursor.profileVersion(), cursor.updatedAt());
    }

    public static SourceCursorResponse empty(UUID sourceId) {
        return new SourceCursorResponse(sourceId, SourceCursor.DEFAULT_TARGET_ID, null, null, null);
    }
}
