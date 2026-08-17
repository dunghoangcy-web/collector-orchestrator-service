package vn.ebs.collector.orchestrator.application.job;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.job.retry.FailureContext;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;
import vn.ebs.collector.orchestrator.domain.job.retry.RepairAction;
import vn.ebs.collector.orchestrator.domain.job.retry.RetryBackoff;
import vn.ebs.collector.orchestrator.domain.job.retry.RetryClassifier;
import vn.ebs.collector.orchestrator.domain.job.retry.RetryDecision;
import vn.ebs.collector.orchestrator.domain.job.retry.RetryPolicy;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * The single decision point turning a failed attempt into either a retry (requeue) or a give-up
 * (dead-letter). Shared by the completion listener, the transport-DLQ handler, and the stuck-attempt
 * watchdog — see phase-03 design doc, section "Application layer", for why this class must stay
 * route-neutral and reused as-is by later routes (Facebook, etc.).
 */
@Service
public class JobFailureHandler {

    private static final Logger log = LoggerFactory.getLogger(JobFailureHandler.class);

    private final CrawlJobRepository crawlJobRepository;
    private final SourceCursorRepository sourceCursorRepository;
    private final SourceLifecycleService sourceLifecycleService;
    private final DeadLetterService deadLetterService;
    private final RetryClassifier retryClassifier;
    private final OrchestratorProperties properties;

    public JobFailureHandler(CrawlJobRepository crawlJobRepository,
                              SourceCursorRepository sourceCursorRepository,
                              SourceLifecycleService sourceLifecycleService,
                              DeadLetterService deadLetterService,
                              RetryClassifier retryClassifier,
                              OrchestratorProperties properties) {
        this.crawlJobRepository = crawlJobRepository;
        this.sourceCursorRepository = sourceCursorRepository;
        this.sourceLifecycleService = sourceLifecycleService;
        this.deadLetterService = deadLetterService;
        this.retryClassifier = retryClassifier;
        this.properties = properties;
    }

    /**
     * Full classify+decide path — used whenever a producer (crawler-service, or our own DLQ listener
     * acting on its behalf) reported a terminal failure that needs retry/give-up classification.
     */
    @Transactional
    public void handleFailure(CrawlJob job, UUID lastExecutionId, String correlationId,
                               ExecutionOutcome lastAttemptOutcome, String errorCode, String errorMessage,
                               Boolean producerRetryable, Integer retryAfterSeconds, boolean requestCarriedCursor) {
        if (job.isTerminal()) {
            log.info("Bỏ qua completion đến trễ cho job {} đã đóng (status={})", job.jobId(), job.status());
            return;
        }

        FailureContext ctx = new FailureContext(errorCode, producerRetryable, retryAfterSeconds,
                requestCarriedCursor, job.attemptCount(), job.maxAttempts());
        RetryBackoff backoff = new RetryBackoff(
                Duration.ofSeconds(properties.retryBackoffBaseSeconds()),
                Duration.ofSeconds(properties.retryBackoffMaxSeconds()));
        RetryDecision decision = RetryPolicy.decide(ctx, retryClassifier, backoff);

        switch (decision) {
            case RetryDecision.Retry retry -> {
                if (retry.repairs().contains(RepairAction.CLEAR_SOURCE_CURSOR)) {
                    sourceCursorRepository.delete(job.sourceId(), SourceCursor.DEFAULT_TARGET_ID);
                }
                // Pending retry never touches SourceLifecycleService — see phase-03 design doc,
                // "Retry (đang chờ) KHÔNG tính vào consecutive_job_failures của source".
                crawlJobRepository.requeueForRetry(job.jobId(), errorCode, errorMessage, retry.delay());
            }
            case RetryDecision.GiveUp giveUp -> giveUpInternal(job, lastExecutionId, correlationId,
                    lastAttemptOutcome, giveUp.reason(), errorCode, errorMessage);
        }
    }

    /**
     * Low-level give-up primitive — used when there is no producer decision to classify:
     * dispatch-side give-ups where a job could never even be attempted.
     */
    @Transactional
    public void giveUp(CrawlJob job, UUID lastExecutionId, String correlationId,
                        GiveUpReason reason, String errorCode, String errorMessage) {
        giveUpInternal(job, lastExecutionId, correlationId, ExecutionOutcome.zero(), reason, errorCode, errorMessage);
    }

    private void giveUpInternal(CrawlJob job, UUID lastExecutionId, String correlationId,
                                 ExecutionOutcome outcome, GiveUpReason reason,
                                 String errorCode, String errorMessage) {
        Optional<CrawlJob> updated = crawlJobRepository.applyAttemptOutcome(job.jobId(),
                CrawlJobStatus.DEAD_LETTERED, outcome, errorCode, errorMessage, true, Instant.now());
        if (updated.isEmpty()) {
            log.info("Bỏ qua give-up cho job {} — job đã chuyển trạng thái ở nơi khác trước đó", job.jobId());
            return;
        }
        CrawlJob current = updated.get();
        deadLetterService.open(new JobDeadLetter(
                null, job.jobId(), current.sourceId(), job.route(), reason, errorCode, errorMessage,
                current.attemptCount(), lastExecutionId, correlationId, null, DeadLetterStatus.OPEN,
                null, null, null, null, null, null));
        sourceLifecycleService.applyJobOutcome(current.sourceId(), CrawlJobStatus.DEAD_LETTERED, outcome.published());
    }
}
