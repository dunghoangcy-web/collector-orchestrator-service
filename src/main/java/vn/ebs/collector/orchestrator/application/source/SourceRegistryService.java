package vn.ebs.collector.orchestrator.application.source;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceStatusHistoryRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceStatusHistory;
import vn.ebs.collector.orchestrator.domain.source.SourceValidation;
import vn.ebs.collector.orchestrator.domain.source.StatusChangeReason;

import java.util.List;
import java.util.UUID;

@Service
public class SourceRegistryService {

    private static final int DEFAULT_FAILURE_THRESHOLD = 5;

    private final SourceRepository sourceRepository;
    private final SourceStatusHistoryRepository statusHistoryRepository;

    public SourceRegistryService(SourceRepository sourceRepository,
                                 SourceStatusHistoryRepository statusHistoryRepository) {
        this.sourceRepository = sourceRepository;
        this.statusHistoryRepository = statusHistoryRepository;
    }

    @Transactional
    public Source create(CreateSourceCommand command) {
        Source draft = new Source(
                null,
                command.name(),
                command.sourceType(),
                command.baseUrl(),
                command.allowedDomains(),
                SourceStatus.DRAFT,
                command.crawlMethod() != null ? command.crawlMethod() : CrawlMethod.SITE_PROFILE_RULE,
                command.respectRobotsTxt() == null || command.respectRobotsTxt(),
                command.allowHeuristicFallback() != null && command.allowHeuristicFallback(),
                command.objective(),
                command.defaultPriority() != null ? command.defaultPriority() : 5,
                command.defaultMaxItems() != null ? command.defaultMaxItems() : 20,
                0,
                command.failureThreshold() != null ? command.failureThreshold() : DEFAULT_FAILURE_THRESHOLD,
                null,
                null
        );
        SourceValidation.validate(draft);
        Source created = sourceRepository.insert(draft);
        statusHistoryRepository.insert(new SourceStatusHistory(
                null, created.id(), null, SourceStatus.DRAFT, StatusChangeReason.SYSTEM, null, null, null));
        return created;
    }

    public Source get(UUID id) {
        return sourceRepository.findById(id)
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_FOUND,
                        "Không tìm thấy source " + id));
    }

    public List<Source> list(SourceStatus statusFilter, int limit, int offset) {
        return sourceRepository.list(statusFilter, limit, offset);
    }

    @Transactional
    public Source update(UUID id, UpdateSourceCommand command) {
        Source current = sourceRepository.findByIdForUpdate(id)
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_FOUND,
                        "Không tìm thấy source " + id));
        Source merged = command.mergeInto(current);
        SourceValidation.validate(merged);
        return sourceRepository.update(merged);
    }

    @Transactional
    public void delete(UUID id) {
        if (!sourceRepository.deleteById(id)) {
            throw new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_FOUND, "Không tìm thấy source " + id);
        }
    }
}
