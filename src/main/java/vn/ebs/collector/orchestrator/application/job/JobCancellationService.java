package vn.ebs.collector.orchestrator.application.job;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;

import java.time.Instant;
import java.util.UUID;

/**
 * Best-effort operator cancel — only reaches {@code CrawlJobRepository.cancel}, which only
 * transitions from QUEUED/DISPATCHED/RUNNING. Cannot reach into crawler-service to stop an
 * execution already in flight there; a late completion for a cancelled job is a documented no-op
 * (see {@code ExecutionCompletionService}/{@code JobFailureHandler} terminal-job guards).
 */
@Service
public class JobCancellationService {

    private static final Logger log = LoggerFactory.getLogger(JobCancellationService.class);

    private final CrawlJobRepository crawlJobRepository;

    public JobCancellationService(CrawlJobRepository crawlJobRepository) {
        this.crawlJobRepository = crawlJobRepository;
    }

    @Transactional
    public CrawlJob cancel(UUID jobId, String actor, String note) {
        log.info("Hủy job {} theo yêu cầu actor={}", jobId, actor);
        return crawlJobRepository.cancel(jobId, note, Instant.now())
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.JOB_NOT_CANCELLABLE,
                        "Job " + jobId + " không tồn tại hoặc không còn ở trạng thái có thể hủy (QUEUED/DISPATCHED/RUNNING)"));
    }
}
