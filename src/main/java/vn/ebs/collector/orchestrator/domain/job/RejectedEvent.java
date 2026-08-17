package vn.ebs.collector.orchestrator.domain.job;

import java.time.Instant;
import java.util.UUID;

/** Evidence row for a Kafka message that could not be assigned to any attempt/job. */
public record RejectedEvent(
        UUID id,
        String topic,
        String eventType,
        UUID eventId,
        RejectedEventReason reasonCode,
        String correlationId,
        String errorMessage,
        String payload,
        Instant createdAt
) {
}
