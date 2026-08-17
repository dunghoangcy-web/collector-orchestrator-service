package vn.ebs.collector.orchestrator.api;

import java.time.Instant;

/** Uniform REST error shape used across the platform (docs/architecture/06-api-event-contracts.md). */
public record ErrorEnvelope(String code, String message, Object details, String correlationId, Instant timestamp) {
}
