package vn.ebs.collector.orchestrator.application.job;

import java.util.UUID;

public record FacebookDispatchRequested(UUID executionId, UUID jobId, UUID leaseId,
                                        String correlationId, String requestJson) {}
