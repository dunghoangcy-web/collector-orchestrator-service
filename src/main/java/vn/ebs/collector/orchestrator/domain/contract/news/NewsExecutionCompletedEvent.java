package vn.ebs.collector.orchestrator.domain.contract.news;

import java.time.Instant;
import java.util.UUID;

/** Mirrors contracts/json-schema/news-execution-completed-event.schema.json. Consumer side. */
public record NewsExecutionCompletedEvent(
        UUID eventId,
        String eventType,
        String eventVersion,
        Instant occurredAt,
        String producer,
        String correlationId,
        NewsExecutionSummary payload
) {
    public static final String EVENT_TYPE = "collector.news.execution.completed";
}
