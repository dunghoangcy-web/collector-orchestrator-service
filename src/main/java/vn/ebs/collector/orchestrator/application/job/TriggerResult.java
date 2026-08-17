package vn.ebs.collector.orchestrator.application.job;

import java.util.List;
import java.util.UUID;

public record TriggerResult(UUID operationId, List<TriggeredJob> jobs) {
}
