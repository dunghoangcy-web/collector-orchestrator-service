package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.source.SourceStatusHistory;

import java.util.List;
import java.util.UUID;

public interface SourceStatusHistoryRepository {

    SourceStatusHistory insert(SourceStatusHistory entry);

    List<SourceStatusHistory> listBySource(UUID sourceId, int limit, int offset);
}
