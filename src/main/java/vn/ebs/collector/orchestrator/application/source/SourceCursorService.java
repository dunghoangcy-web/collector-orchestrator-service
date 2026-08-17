package vn.ebs.collector.orchestrator.application.source;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.util.Optional;
import java.util.UUID;

/** NEWS sources have a single whole-source cursor — target CRUD arrives in Phase 5 for Facebook. */
@Service
public class SourceCursorService {

    private final SourceRepository sourceRepository;
    private final SourceCursorRepository sourceCursorRepository;

    public SourceCursorService(SourceRepository sourceRepository, SourceCursorRepository sourceCursorRepository) {
        this.sourceRepository = sourceRepository;
        this.sourceCursorRepository = sourceCursorRepository;
    }

    public Optional<SourceCursor> get(UUID sourceId) {
        requireSourceExists(sourceId);
        return sourceCursorRepository.find(sourceId, SourceCursor.DEFAULT_TARGET_ID);
    }

    @Transactional
    public void reset(UUID sourceId) {
        requireSourceExists(sourceId);
        sourceCursorRepository.delete(sourceId, SourceCursor.DEFAULT_TARGET_ID);
    }

    private void requireSourceExists(UUID sourceId) {
        if (sourceRepository.findById(sourceId).isEmpty()) {
            throw new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_FOUND, "Không tìm thấy source " + sourceId);
        }
    }
}
