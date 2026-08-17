package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.outbox.OutboxEvent;

import java.util.List;
import java.util.UUID;

public interface OutboxRepository {

    void insert(OutboxEvent event);

    List<OutboxEvent> claimBatch(int limit);

    void markPublished(UUID id);

    void markFailed(UUID id, String errorMessage);
}
