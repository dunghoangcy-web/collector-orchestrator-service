package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SourceRepository {

    Source insert(Source source);

    Optional<Source> findById(UUID id);

    /** SELECT ... FOR UPDATE — used by lifecycle actions to serialize concurrent writes. */
    Optional<Source> findByIdForUpdate(UUID id);

    List<Source> list(SourceStatus statusFilter, int limit, int offset);

    /** Updates only the operator-editable columns; never touches status or the failure counter. */
    Source update(Source source);

    /** @return false when no row matched.
     * @throws vn.ebs.collector.orchestrator.domain.error.OrchestratorException(SOURCE_HAS_HISTORY)
     *         on an FK violation from crawl_job. */
    boolean deleteById(UUID id);

    Optional<Source> incrementFailureCounter(UUID id);

    void resetFailureCounter(UUID id);

    Source updateStatus(UUID id, SourceStatus newStatus, boolean resetFailureCounter);
}
