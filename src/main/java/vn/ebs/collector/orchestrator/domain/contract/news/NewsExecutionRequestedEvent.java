package vn.ebs.collector.orchestrator.domain.contract.news;

import java.time.Instant;
import java.util.UUID;

/** Mirrors contracts/json-schema/news-execution-requested-event.schema.json. Producer side only. */
public record NewsExecutionRequestedEvent(
        UUID eventId,
        String eventType,
        String eventVersion,
        Instant occurredAt,
        String producer,
        String correlationId,
        NewsExecutionRequest payload
) {
    public static final String EVENT_TYPE = "collector.news.execution.requested";
    public static final String EVENT_VERSION = "1.0";
    public static final String PRODUCER = "collector-orchestrator-service";

    public static NewsExecutionRequestedEvent of(NewsExecutionRequest payload) {
        return new NewsExecutionRequestedEvent(
                UUID.randomUUID(), EVENT_TYPE, EVENT_VERSION, Instant.now(), PRODUCER,
                payload.correlationId(), payload);
    }
}
