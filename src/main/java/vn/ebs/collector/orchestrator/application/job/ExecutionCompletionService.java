package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.ConsumedEventRepository;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.application.port.out.RejectedEventRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStatus;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionCompletedEvent;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionSummary;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;
import vn.ebs.collector.orchestrator.domain.job.RejectedEvent;
import vn.ebs.collector.orchestrator.domain.job.RejectedEventReason;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.time.Instant;
import java.util.Optional;

@Service
public class ExecutionCompletionService {

    private static final Logger log = LoggerFactory.getLogger(ExecutionCompletionService.class);

    private final ConsumedEventRepository consumedEventRepository;
    private final JobAttemptRepository jobAttemptRepository;
    private final CrawlJobRepository crawlJobRepository;
    private final SourceCursorRepository sourceCursorRepository;
    private final SourceLifecycleService sourceLifecycleService;
    private final JobFailureHandler jobFailureHandler;
    private final RejectedEventRepository rejectedEventRepository;
    private final OrchestratorProperties properties;
    private final ObjectMapper objectMapper;

    public ExecutionCompletionService(ConsumedEventRepository consumedEventRepository,
                                       JobAttemptRepository jobAttemptRepository,
                                       CrawlJobRepository crawlJobRepository,
                                       SourceCursorRepository sourceCursorRepository,
                                       SourceLifecycleService sourceLifecycleService,
                                       JobFailureHandler jobFailureHandler,
                                       RejectedEventRepository rejectedEventRepository,
                                       OrchestratorProperties properties,
                                       ObjectMapper objectMapper) {
        this.consumedEventRepository = consumedEventRepository;
        this.jobAttemptRepository = jobAttemptRepository;
        this.crawlJobRepository = crawlJobRepository;
        this.sourceCursorRepository = sourceCursorRepository;
        this.sourceLifecycleService = sourceLifecycleService;
        this.jobFailureHandler = jobFailureHandler;
        this.rejectedEventRepository = rejectedEventRepository;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void apply(NewsExecutionCompletedEvent event) {
        if (event.eventId() != null && !consumedEventRepository.recordIfNew(event.eventId(), NewsExecutionCompletedEvent.EVENT_TYPE)) {
            log.info("Bỏ qua completed event trùng lặp event_id={}", event.eventId());
            return;
        }

        NewsExecutionSummary summary = event.payload();
        if (summary.status() == ExecutionStatus.ACCEPTED || summary.status() == ExecutionStatus.RUNNING) {
            log.error("Nhận completed event với status non-terminal {} cho execution {} — vi phạm contract",
                    summary.status(), summary.executionId());
            rejectEvent(event, RejectedEventReason.NON_TERMINAL_STATUS,
                    "Nhận completed event với status non-terminal " + summary.status());
            return;
        }

        Optional<JobAttempt> attemptOpt = jobAttemptRepository.findByExecutionId(summary.executionId());
        if (attemptOpt.isEmpty()) {
            log.warn("Nhận completed event cho execution_id không rõ {}", summary.executionId());
            rejectEvent(event, RejectedEventReason.UNKNOWN_EXECUTION,
                    "Không tìm thấy job_attempt cho execution_id " + summary.executionId());
            return;
        }
        JobAttempt attempt = attemptOpt.get();
        if (attempt.status() != AttemptStatus.DISPATCHED && attempt.status() != AttemptStatus.RUNNING) {
            log.warn("Bỏ qua completed event đến trễ cho execution {} (đã ở trạng thái {})",
                    summary.executionId(), attempt.status());
            rejectEvent(event, RejectedEventReason.STALE_ATTEMPT,
                    "Attempt đã ở trạng thái " + attempt.status() + " — bỏ qua completed event đến trễ/trùng lặp");
            return;
        }

        String errorCode = summary.error() != null ? summary.error().code().name() : null;
        String errorMessage = summary.error() != null ? summary.error().message() : null;
        Boolean retryable = summary.error() != null ? summary.error().retryable() : null;
        Integer retryAfter = summary.error() != null ? summary.error().retryAfterSeconds() : null;
        Instant now = Instant.now();

        // Records the attempt's own outcome regardless of what happens next to the job — this is
        // evidence of what crawler-service reported, independent of our own retry/DLQ decision.
        jobAttemptRepository.applySummary(summary.executionId(), mapAttemptStatus(summary.status()),
                writeJson(summary), summary.nextCursor(), errorCode, errorMessage, retryable, retryAfter,
                summary.crawlerVersion(), now);

        ExecutionOutcome delta = summary.stats() != null
                ? new ExecutionOutcome(summary.stats().discovered(), summary.stats().crawled(),
                        summary.stats().published(), summary.stats().duplicate(), summary.stats().failed())
                : ExecutionOutcome.zero();

        switch (summary.status()) {
            case SUCCEEDED, PARTIAL -> {
                Optional<CrawlJob> updatedJob = crawlJobRepository.applyAttemptOutcome(attempt.jobId(),
                        mapJobStatus(summary.status()), delta, errorCode, errorMessage, true, now);
                // Cursor is only meaningful on a successful/partial outcome — a FAILED summary's
                // next_cursor encodes discovered-not-published URLs and must never be persisted.
                // Always use our own job's sourceId, never the collector-supplied summary.sourceId()
                // — that value is producer input and must never drive our own state machine.
                if (updatedJob.isPresent() && summary.nextCursor() != null) {
                    sourceCursorRepository.upsert(updatedJob.get().sourceId(), SourceCursor.DEFAULT_TARGET_ID,
                            summary.nextCursor(), summary.siteProfileVersion());
                }
                updatedJob.ifPresent(job ->
                        sourceLifecycleService.applyJobOutcome(job.sourceId(), job.status(), delta.published()));
            }
            case CANCELLED -> {
                // CANCELLED never touches the cursor either — same principle as the FAILED case below.
                Optional<CrawlJob> updatedJob = crawlJobRepository.applyAttemptOutcome(attempt.jobId(),
                        CrawlJobStatus.CANCELLED, delta, errorCode, errorMessage, true, now);
                // SourceHealthPolicy already treats CANCELLED as NEUTRAL — this call is a documented
                // no-op, kept only for consistency with the other terminal branches.
                updatedJob.ifPresent(job ->
                        sourceLifecycleService.applyJobOutcome(job.sourceId(), job.status(), delta.published()));
            }
            case FAILED -> {
                // Never call applyAttemptOutcome or touch the cursor here — a FAILED summary's
                // next_cursor encodes discovered-not-published URLs, not a safe resume point. Hand
                // off entirely to JobFailureHandler, the single retry/give-up decision point.
                Optional<CrawlJob> jobOpt = crawlJobRepository.findById(attempt.jobId());
                if (jobOpt.isEmpty()) {
                    log.error("Không tìm thấy job {} cho attempt FAILED execution {}", attempt.jobId(), summary.executionId());
                    return;
                }
                CrawlJob job = jobOpt.get();
                if (job.isTerminal()) {
                    log.info("Bỏ qua completion FAILED đến trễ cho job {} đã đóng (status={})", job.jobId(), job.status());
                    return;
                }
                // Did we have a cursor on file when this attempt was dispatched? That is what
                // STALE_LOCAL_STATE's repair logic needs to know whether to clear it.
                boolean requestCarriedCursor = sourceCursorRepository
                        .find(job.sourceId(), SourceCursor.DEFAULT_TARGET_ID).isPresent();
                jobFailureHandler.handleFailure(job, summary.executionId(), summary.correlationId(), delta,
                        errorCode, errorMessage, retryable, retryAfter, requestCarriedCursor);
            }
            case ACCEPTED, RUNNING -> throw new IllegalStateException("unreachable: filtered earlier");
        }
    }

    private void rejectEvent(NewsExecutionCompletedEvent event, RejectedEventReason reason, String errorMessage) {
        NewsExecutionSummary summary = event.payload();
        rejectedEventRepository.insert(new RejectedEvent(null, properties.newsCompletedTopic(), event.eventType(),
                event.eventId(), reason, summary != null ? summary.correlationId() : null, errorMessage,
                writeJson(event), null));
    }

    private AttemptStatus mapAttemptStatus(ExecutionStatus status) {
        return switch (status) {
            case SUCCEEDED -> AttemptStatus.SUCCEEDED;
            case PARTIAL -> AttemptStatus.PARTIAL;
            case FAILED -> AttemptStatus.FAILED;
            case CANCELLED -> AttemptStatus.CANCELLED;
            case ACCEPTED, RUNNING -> throw new IllegalStateException("unreachable: filtered earlier");
        };
    }

    /**
     * Only SUCCEEDED/PARTIAL map through here. {@code CrawlJobStatus.CANCELLED} is applied as a
     * literal at its own call site, and {@code CrawlJobStatus.FAILED} is no longer produced by this
     * flow at all — a FAILED summary is handed off to {@link JobFailureHandler}, which resolves to
     * either QUEUED (retry) or DEAD_LETTERED (give-up). The FAILED status stays in the enum only for
     * historical rows, never written by completion handling anymore.
     */
    private CrawlJobStatus mapJobStatus(ExecutionStatus status) {
        return switch (status) {
            case SUCCEEDED -> CrawlJobStatus.COMPLETED;
            case PARTIAL -> CrawlJobStatus.PARTIAL_SUCCESS;
            default -> throw new IllegalStateException("mapJobStatus chỉ áp dụng cho SUCCEEDED/PARTIAL");
        };
    }

    private String writeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
