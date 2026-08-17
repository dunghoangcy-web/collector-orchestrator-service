package vn.ebs.collector.orchestrator.application.source;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceStatusHistoryRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceHealthPolicy;
import vn.ebs.collector.orchestrator.domain.source.SourceHealthSignal;
import vn.ebs.collector.orchestrator.domain.source.SourceStateMachine;
import vn.ebs.collector.orchestrator.domain.source.SourceStateMachine.Action;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceStatusHistory;
import vn.ebs.collector.orchestrator.domain.source.StatusChangeReason;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The only class in the system that writes collector.source.status — including auto-escalation. */
@Service
public class SourceLifecycleService {

    private static final Logger log = LoggerFactory.getLogger(SourceLifecycleService.class);
    static final String SYSTEM_ACTOR = "system:collector-orchestrator";

    private final SourceRepository sourceRepository;
    private final SourceStatusHistoryRepository statusHistoryRepository;
    private final SiteProfileCatalog siteProfileCatalog;

    public SourceLifecycleService(SourceRepository sourceRepository,
                                  SourceStatusHistoryRepository statusHistoryRepository,
                                  SiteProfileCatalog siteProfileCatalog) {
        this.sourceRepository = sourceRepository;
        this.statusHistoryRepository = statusHistoryRepository;
        this.siteProfileCatalog = siteProfileCatalog;
    }

    @Transactional
    public Source activate(UUID sourceId, String actor, String note) {
        return transition(sourceId, Action.ACTIVATE, StatusChangeReason.MANUAL, actor, note);
    }

    @Transactional
    public Source pause(UUID sourceId, String actor, String note) {
        return transition(sourceId, Action.PAUSE, StatusChangeReason.MANUAL, actor, note);
    }

    @Transactional
    public Source disable(UUID sourceId, String actor, String note) {
        return transition(sourceId, Action.DISABLE, StatusChangeReason.MANUAL, actor, note);
    }

    @Transactional
    public Source reset(UUID sourceId, String actor, String note) {
        return transition(sourceId, Action.RESET, StatusChangeReason.MANUAL, actor, note);
    }

    public List<SourceStatusHistory> history(UUID sourceId, int limit, int offset) {
        return statusHistoryRepository.listBySource(sourceId, limit, offset);
    }

    /** Called by ExecutionCompletionService / NewsDlqHandlingService inside their own transaction. */
    @Transactional
    public void applyJobOutcome(UUID sourceId, CrawlJobStatus terminalStatus, int itemsPublished) {
        SourceHealthSignal signal = SourceHealthPolicy.signalFor(terminalStatus, itemsPublished);
        switch (signal) {
            case NEUTRAL -> {
                // no-op: cancellations/non-terminal states don't move the failure streak
            }
            case RECOVERY -> sourceRepository.resetFailureCounter(sourceId);
            case FAILURE -> {
                Optional<Source> updated = sourceRepository.incrementFailureCounter(sourceId);
                if (updated.isEmpty()) {
                    log.warn("Không tăng được consecutive_job_failures cho source {} (không tìm thấy)", sourceId);
                    return;
                }
                Source source = updated.get();
                if (SourceHealthPolicy.shouldEscalate(source.status(), source.consecutiveJobFailures(),
                        source.failureThreshold())) {
                    SourceStatus next = SourceStateMachine.apply(source.status(), Action.ESCALATE_TO_ERROR);
                    sourceRepository.updateStatus(sourceId, next, SourceStateMachine.resetsFailureCounter(Action.ESCALATE_TO_ERROR));
                    statusHistoryRepository.insert(new SourceStatusHistory(
                            null, sourceId, source.status(), next, StatusChangeReason.FAILURE_THRESHOLD,
                            SYSTEM_ACTOR,
                            "consecutive_job_failures=" + source.consecutiveJobFailures()
                                    + " >= failure_threshold=" + source.failureThreshold(),
                            null));
                }
            }
        }
    }

    private Source transition(UUID sourceId, Action action, StatusChangeReason reason, String actor, String note) {
        Source current = sourceRepository.findByIdForUpdate(sourceId)
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_FOUND,
                        "Không tìm thấy source " + sourceId));
        SourceStatus next = SourceStateMachine.apply(current.status(), action);
        boolean requiresSiteProfile = current.crawlMethod() == vn.ebs.collector.orchestrator.domain.source.CrawlMethod.SITE_PROFILE_RULE
                && (current.sourceType() == vn.ebs.collector.orchestrator.domain.source.SourceType.NEWSPAPER
                || current.sourceType() == vn.ebs.collector.orchestrator.domain.source.SourceType.NEWS_SITE);
        if (action == Action.ACTIVATE && requiresSiteProfile && siteProfileCatalog.findActiveProfile(sourceId).isEmpty()) {
            throw new OrchestratorException(OrchestratorErrorCode.NO_ACTIVE_SITE_PROFILE,
                    "Không có site profile ACTIVE cho source này bên crawler-service");
        }
        Source updated = sourceRepository.updateStatus(sourceId, next, SourceStateMachine.resetsFailureCounter(action));
        statusHistoryRepository.insert(new SourceStatusHistory(
                null, sourceId, current.status(), next, reason, actor, note, null));
        return updated;
    }
}
