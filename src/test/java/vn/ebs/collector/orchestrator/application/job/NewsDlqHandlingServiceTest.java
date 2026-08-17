package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionDlqEvent;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NewsDlqHandlingServiceTest {

    @Mock
    private JobAttemptRepository jobAttemptRepository;
    @Mock
    private CrawlJobRepository crawlJobRepository;
    @Mock
    private JobFailureHandler jobFailureHandler;

    private NewsDlqHandlingService service;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        service = new NewsDlqHandlingService(jobAttemptRepository, crawlJobRepository, jobFailureHandler, objectMapper);
    }

    private NewsExecutionDlqEvent dlqEvent(UUID executionId) {
        String payload = "{\"payload\":{\"execution_id\":\"" + executionId + "\"}}";
        return new NewsExecutionDlqEvent(UUID.randomUUID(), NewsExecutionDlqEvent.EVENT_TYPE, "1.0",
                Instant.now(), "crawler-service", "corr-1", "SCHEMA_VALIDATION_FAILED",
                "request không hợp lệ", payload);
    }

    private JobAttempt attempt(UUID executionId, UUID jobId, AttemptStatus status) {
        return new JobAttempt(executionId, jobId, 1, UUID.randomUUID(), CollectorRoute.CRAWLER_NEWS,
                UUID.randomUUID(), 1, "corr-1", "{}", status, null, null, null, null,
                null, null, null, Instant.now().plusSeconds(900), Instant.now(), null, Instant.now());
    }

    private CrawlJob job(UUID jobId, UUID sourceId, CrawlJobStatus status) {
        return new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, status, 5, null, null, null, 900, "corr-1", null,
                1, 3, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());
    }

    @Test
    void unparseableExecutionIdIsANoOp() {
        NewsExecutionDlqEvent event = new NewsExecutionDlqEvent(UUID.randomUUID(), NewsExecutionDlqEvent.EVENT_TYPE,
                "1.0", Instant.now(), "crawler-service", "corr-1", "SCHEMA_VALIDATION_FAILED",
                "boom", "not-json");

        service.handle(event);

        verifyNoInteractions(jobAttemptRepository, crawlJobRepository, jobFailureHandler);
    }

    @Test
    void unknownExecutionIdIsANoOp() {
        UUID executionId = UUID.randomUUID();
        when(jobAttemptRepository.findByExecutionId(executionId)).thenReturn(Optional.empty());

        service.handle(dlqEvent(executionId));

        verifyNoInteractions(crawlJobRepository, jobFailureHandler);
    }

    @Test
    void staleAttemptIsANoOp() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.FAILED)));

        service.handle(dlqEvent(executionId));

        verifyNoInteractions(crawlJobRepository, jobFailureHandler);
    }

    @Test
    void jobAlreadyTerminalIsANoOpAndNeverMarksTheAttempt() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.DISPATCHED)));
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(job(jobId, sourceId, CrawlJobStatus.DEAD_LETTERED)));

        service.handle(dlqEvent(executionId));

        verify(jobAttemptRepository, org.mockito.Mockito.never()).applySummary(
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        verifyNoInteractions(jobFailureHandler);
    }

    @Test
    void marksAttemptFailedAndDelegatesToJobFailureHandler() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.DISPATCHED)));
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.DISPATCHED);
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(job));

        service.handle(dlqEvent(executionId));

        verify(jobAttemptRepository).applySummary(eq(executionId), eq(AttemptStatus.FAILED), eq("{}"),
                isNull(), eq("PUBLISH_CONTRACT_REJECTED"), eq("request không hợp lệ"), eq(false),
                isNull(), isNull(), org.mockito.ArgumentMatchers.any(Instant.class));
        verify(jobFailureHandler).handleFailure(eq(job), eq(executionId), eq("corr-1"), eq(ExecutionOutcome.zero()),
                eq("PUBLISH_CONTRACT_REJECTED"), eq("request không hợp lệ"), eq(false), isNull(), eq(false));
    }
}
