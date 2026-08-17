package vn.ebs.collector.orchestrator.application.job;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;
import vn.ebs.collector.orchestrator.domain.job.retry.NewsRetryClassifier;

import java.time.Instant;
import java.util.Optional;

/**
 * Reclaims attempts stuck past their deadline with no completed event ever arriving — crashed
 * crawler worker, dropped Kafka message, network partition, etc. Claims and processes exactly one
 * attempt per transaction (never a batch) so a single row's follow-up processing failing partway
 * through can never leave an orphaned attempt: {@code job_attempt} moving to TIMED_OUT and
 * {@code crawl_job} moving to QUEUED/DEAD_LETTERED always commit together.
 */
@Service
public class StuckAttemptProcessor {

    private static final Logger log = LoggerFactory.getLogger(StuckAttemptProcessor.class);

    /** Synthetic, route-neutral error code — always classifies ALWAYS_RETRY (see NewsRetryClassifier). */
    private static final String ERROR_CODE = NewsRetryClassifier.ATTEMPT_TIMED_OUT;
    private static final String ERROR_MESSAGE = "Attempt vượt quá deadline mà không có completed event";

    private final JobAttemptRepository jobAttemptRepository;
    private final CrawlJobRepository crawlJobRepository;
    private final JobFailureHandler jobFailureHandler;
    private final OrchestratorProperties properties;

    public StuckAttemptProcessor(JobAttemptRepository jobAttemptRepository,
                                  CrawlJobRepository crawlJobRepository,
                                  JobFailureHandler jobFailureHandler,
                                  OrchestratorProperties properties) {
        this.jobAttemptRepository = jobAttemptRepository;
        this.crawlJobRepository = crawlJobRepository;
        this.jobFailureHandler = jobFailureHandler;
        this.properties = properties;
    }

    /** @return true if an attempt was claimed and processed, false if nothing was stuck. */
    @Transactional
    public boolean processOne() {
        Optional<JobAttempt> claimedOpt = jobAttemptRepository.claimOneTimedOut(properties.watchdogGraceSeconds());
        if (claimedOpt.isEmpty()) {
            return false;
        }
        JobAttempt claimedAttempt = claimedOpt.get();

        // Never persist a cursor on timeout (nextCursor always null) — we have no evidence from a
        // timed-out attempt about what was actually published, so there is nothing safe to resume from.
        jobAttemptRepository.applySummary(claimedAttempt.executionId(), AttemptStatus.TIMED_OUT, "{}", null,
                ERROR_CODE, ERROR_MESSAGE, true, null, null, Instant.now());

        Optional<CrawlJob> jobOpt = crawlJobRepository.findById(claimedAttempt.jobId());
        if (jobOpt.isEmpty()) {
            log.error("Không tìm thấy job {} cho attempt timeout {}", claimedAttempt.jobId(), claimedAttempt.executionId());
            return true;
        }
        CrawlJob job = jobOpt.get();
        if (job.isTerminal()) {
            log.info("Job {} đã đóng (status={}) trước khi watchdog xử lý attempt timeout {}",
                    job.jobId(), job.status(), claimedAttempt.executionId());
            return true;
        }

        jobFailureHandler.handleFailure(job, claimedAttempt.executionId(), claimedAttempt.correlationId(),
                ExecutionOutcome.zero(), ERROR_CODE, ERROR_MESSAGE, true, null, false);
        return true;
    }
}
