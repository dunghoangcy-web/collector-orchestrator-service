package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.util.Optional;
import java.util.UUID;

public interface SourceCursorRepository {

    Optional<SourceCursor> find(UUID sourceId, String targetId);

    void upsert(UUID sourceId, String targetId, String cursorValue, Integer profileVersion);

    void delete(UUID sourceId, String targetId);
}
