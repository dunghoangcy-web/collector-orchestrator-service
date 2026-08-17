package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionDlqEvent;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
public class NewsDlqHandlingService {

    private static final Logger log = LoggerFactory.getLogger(NewsDlqHandlingService.class);
    private static final String ERROR_CODE = "PUBLISH_CONTRACT_REJECTED";

    private final JobAttemptRepository jobAttemptRepository;
    private final CrawlJobRepository crawlJobRepository;
    private final JobFailureHandler jobFailureHandler;
    private final ObjectMapper objectMapper;

    public NewsDlqHandlingService(JobAttemptRepository jobAttemptRepository,
                                   CrawlJobRepository crawlJobRepository,
                                   JobFailureHandler jobFailureHandler,
                                   ObjectMapper objectMapper) {
        this.jobAttemptRepository = jobAttemptRepository;
        this.crawlJobRepository = crawlJobRepository;
        this.jobFailureHandler = jobFailureHandler;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void handle(NewsExecutionDlqEvent event) {
        UUID executionId = extractExecutionId(event.originalPayload());
        if (executionId == null) {
            log.error("DLQ event không parse được execution_id, correlation_id={}, message={}",
                    event.correlationId(), event.message());
            return;
        }
        Optional<JobAttempt> attemptOpt = jobAttemptRepository.findByExecutionId(executionId);
        if (attemptOpt.isEmpty()) {
            log.error("DLQ event cho execution_id không rõ {}: {}", executionId, event.message());
            return;
        }
        JobAttempt attempt = attemptOpt.get();
        if (attempt.status() != AttemptStatus.DISPATCHED && attempt.status() != AttemptStatus.RUNNING) {
            return;
        }

        Optional<CrawlJob> jobOpt = crawlJobRepository.findById(attempt.jobId());
        if (jobOpt.isEmpty()) {
            log.error("Không tìm thấy job {} cho DLQ event execution {}", attempt.jobId(), executionId);
            return;
        }
        CrawlJob job = jobOpt.get();
        if (job.isTerminal()) {
            log.info("Bỏ qua DLQ event cho job {} đã đóng (status={})", job.jobId(), job.status());
            return;
        }

        // Still marks this attempt FAILED, independent of the job-level retry/give-up decision below.
        jobAttemptRepository.applySummary(executionId, AttemptStatus.FAILED, "{}", null,
                ERROR_CODE, event.message(), false, null, null, Instant.now());

        // PUBLISH_CONTRACT_REJECTED is intercepted by RetryPolicy.decide before classification and
        // always gives up with CONTRACT_REJECTED — the request is malformed by our own code, retry
        // would not help.
        jobFailureHandler.handleFailure(job, executionId, event.correlationId(), ExecutionOutcome.zero(),
                ERROR_CODE, event.message(), false, null, false);
    }

    private UUID extractExecutionId(String originalPayloadJson) {
        try {
            JsonNode root = objectMapper.readTree(originalPayloadJson);
            String executionIdText = root.path("payload").path("execution_id").asText(null);
            return executionIdText != null ? UUID.fromString(executionIdText) : null;
        } catch (Exception e) {
            return null;
        }
    }
}
