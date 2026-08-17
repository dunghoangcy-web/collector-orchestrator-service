package vn.ebs.collector.orchestrator.domain.operation;

import java.time.Instant;
import java.util.UUID;

public record ApiOperation(
        UUID id,
        String operationType,
        String idempotencyKey,
        String correlationId,
        String requestFingerprint,
        String status,
        String responseJson,
        Instant createdAt
) {
    public static final String STATUS_SUCCEEDED = "SUCCEEDED";
    public static final String STATUS_FAILED = "FAILED";
}
