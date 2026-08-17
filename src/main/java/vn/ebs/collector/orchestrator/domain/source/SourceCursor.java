package vn.ebs.collector.orchestrator.domain.source;

import java.time.Instant;
import java.util.UUID;

public record SourceCursor(
        UUID sourceId,
        String targetId,
        String cursorValue,
        Integer profileVersion,
        Instant updatedAt
) {
    public static final String DEFAULT_TARGET_ID = "-";
}
