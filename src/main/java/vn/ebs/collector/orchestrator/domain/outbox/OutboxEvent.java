package vn.ebs.collector.orchestrator.domain.outbox;

import java.time.Instant;
import java.util.UUID;

public record OutboxEvent(
        UUID id,
        String aggregateType,
        String aggregateId,
        String topic,
        String partitionKey,
        String eventType,
        String payloadJson,
        String status,
        int attempts,
        Instant availableAt,
        Instant claimedAt,
        Instant publishedAt,
        String lastError,
        Instant createdAt
) {
    public static final String STATUS_PENDING = "PENDING";
    public static final String STATUS_PUBLISHING = "PUBLISHING";
    public static final String STATUS_PUBLISHED = "PUBLISHED";
    public static final String STATUS_FAILED = "FAILED";
}
