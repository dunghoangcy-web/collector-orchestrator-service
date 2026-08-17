package vn.ebs.collector.orchestrator.domain.contract.news;

import java.time.Instant;
import java.util.UUID;

/**
 * Mirrors contracts/json-schema/news-execution-dlq-event.schema.json. Produced by crawler-service
 * when a request WE published was malformed — consumed here only for self-diagnosis (finding #14).
 */
public record NewsExecutionDlqEvent(
        UUID eventId,
        String eventType,
        String eventVersion,
        Instant occurredAt,
        String producer,
        String correlationId,
        String errorCode,
        String message,
        String originalPayload
) {
    public static final String EVENT_TYPE = "collector.news.execution.requested.dlq";
}
