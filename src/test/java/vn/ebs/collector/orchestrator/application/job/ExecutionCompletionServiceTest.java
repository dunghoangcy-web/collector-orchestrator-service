package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.ConsumedEventRepository;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.application.port.out.RejectedEventRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.contract.news.CrawlerErrorCode;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionError;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStats;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStatus;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionCompletedEvent;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionSummary;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;
import vn.ebs.collector.orchestrator.domain.job.RejectedEvent;
import vn.ebs.collector.orchestrator.domain.job.RejectedEventReason;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ExecutionCompletionServiceTest {

    @Mock
    private ConsumedEventRepository consumedEventRepository;
    @Mock
    private JobAttemptRepository jobAttemptRepository;
    @Mock
    private CrawlJobRepository crawlJobRepository;
    @Mock
    private SourceCursorRepository sourceCursorRepository;
    @Mock
    private SourceLifecycleService sourceLifecycleService;
    @Mock
    private JobFailureHandler jobFailureHandler;
    @Mock
    private RejectedEventRepository rejectedEventRepository;

    private ExecutionCompletionService service;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        OrchestratorProperties properties = new OrchestratorProperties(
                "collector.news.execution.requested", "collector.news.execution.completed",
                "collector.news.execution.requested.dlq", "http://localhost:8070",
                20, 2000, 50, 1000, 900, 3, 30, 900, 20, 5000, 30, 25000);
        service = new ExecutionCompletionService(consumedEventRepository, jobAttemptRepository, crawlJobRepository,
                sourceCursorRepository, sourceLifecycleService, jobFailureHandler, rejectedEventRepository,
                properties, objectMapper);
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

    private NewsExecutionCompletedEvent completedEvent(NewsExecutionSummary summary) {
        return new NewsExecutionCompletedEvent(UUID.randomUUID(), NewsExecutionCompletedEvent.EVENT_TYPE,
                "1.0", Instant.now(), "crawler-service", summary.correlationId(), summary);
    }

    @Test
    void duplicateEventNeverReachesSourceLifecycle() {
        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(false);
        NewsExecutionSummary summary = new NewsExecutionSummary(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "corr-1", ExecutionStatus.SUCCEEDED, UUID.randomUUID(), 1, null, null, List.of(), null,
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        verifyNoInteractions(sourceLifecycleService, jobAttemptRepository, crawlJobRepository,
                jobFailureHandler, rejectedEventRepository);
    }

    @Test
    void succeededOutcomeUpsertsCursorUsingTheJobsOwnSourceIdNotTheSummarySuppliedOne() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID ourSourceId = UUID.randomUUID();
        UUID untrustedSourceIdFromSummary = UUID.randomUUID();

        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(true);
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.DISPATCHED)));
        CrawlJob updatedJob = job(jobId, ourSourceId, CrawlJobStatus.COMPLETED);
        when(crawlJobRepository.applyAttemptOutcome(eq(jobId), eq(CrawlJobStatus.COMPLETED), any(), any(), any(),
                eq(true), any())).thenReturn(Optional.of(updatedJob));

        NewsExecutionSummary summary = new NewsExecutionSummary(executionId, jobId, untrustedSourceIdFromSummary,
                "corr-1", ExecutionStatus.SUCCEEDED, UUID.randomUUID(), 7,
                new ExecutionStats(5, 5, 5, 0, 0, 100L), "cursor-abc", List.of(), null,
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        verify(sourceCursorRepository).upsert(ourSourceId, SourceCursor.DEFAULT_TARGET_ID, "cursor-abc", 7);
        verify(sourceCursorRepository, never()).upsert(eq(untrustedSourceIdFromSummary), anyString(), anyString(), any());
        verify(sourceLifecycleService).applyJobOutcome(ourSourceId, CrawlJobStatus.COMPLETED, 5);
        verifyNoInteractions(jobFailureHandler, rejectedEventRepository);
    }

    @Test
    void cancelledOutcomeNeverTouchesCursorEvenWhenNextCursorPresent() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();

        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(true);
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.RUNNING)));
        CrawlJob updatedJob = job(jobId, sourceId, CrawlJobStatus.CANCELLED);
        when(crawlJobRepository.applyAttemptOutcome(eq(jobId), eq(CrawlJobStatus.CANCELLED), any(), any(), any(),
                eq(true), any())).thenReturn(Optional.of(updatedJob));

        NewsExecutionSummary summary = new NewsExecutionSummary(executionId, jobId, sourceId,
                "corr-1", ExecutionStatus.CANCELLED, UUID.randomUUID(), 1,
                new ExecutionStats(3, 0, 0, 0, 0, 50L), "cursor-should-be-ignored", List.of(), null,
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        verifyNoInteractions(sourceCursorRepository, jobFailureHandler, rejectedEventRepository);
        verify(sourceLifecycleService).applyJobOutcome(sourceId, CrawlJobStatus.CANCELLED, 0);
    }

    @Test
    void failedOutcomeNeverCallsApplyAttemptOutcomeOrTouchesCursorAndDelegatesToJobFailureHandler() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();

        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(true);
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.DISPATCHED)));
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.DISPATCHED);
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(job));
        when(sourceCursorRepository.find(sourceId, SourceCursor.DEFAULT_TARGET_ID))
                .thenReturn(Optional.of(new SourceCursor(sourceId, SourceCursor.DEFAULT_TARGET_ID, "old-cursor", 1, Instant.now())));

        NewsExecutionSummary summary = new NewsExecutionSummary(executionId, jobId, sourceId,
                "corr-1", ExecutionStatus.FAILED, UUID.randomUUID(), 1,
                new ExecutionStats(0, 0, 0, 0, 5, 100L), "discovered-not-published-urls", List.of(),
                new ExecutionError(CrawlerErrorCode.EXTRACTION_FAILED, "boom", false, null),
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        verify(crawlJobRepository, never()).applyAttemptOutcome(any(), any(), any(), any(), any(), anyBoolean(), any());
        verifyNoInteractions(sourceLifecycleService);
        verify(sourceCursorRepository, never()).upsert(any(), anyString(), anyString(), any());
        verify(jobFailureHandler).handleFailure(eq(job), eq(executionId), eq("corr-1"), any(),
                eq("EXTRACTION_FAILED"), eq("boom"), eq(false), isNull(), eq(true));
        verifyNoInteractions(rejectedEventRepository);
    }

    @Test
    void failedOutcomeOnAlreadyTerminalJobIsANoOp() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();

        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(true);
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.DISPATCHED)));
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(job(jobId, sourceId, CrawlJobStatus.DEAD_LETTERED)));

        NewsExecutionSummary summary = new NewsExecutionSummary(executionId, jobId, sourceId,
                "corr-1", ExecutionStatus.FAILED, UUID.randomUUID(), 1,
                new ExecutionStats(0, 0, 0, 0, 5, 100L), null, List.of(),
                new ExecutionError(CrawlerErrorCode.EXTRACTION_FAILED, "boom", false, null),
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        verifyNoInteractions(jobFailureHandler, sourceLifecycleService, sourceCursorRepository, rejectedEventRepository);
    }

    @Test
    void nonTerminalStatusWritesRejectedEvent() {
        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(true);
        NewsExecutionSummary summary = new NewsExecutionSummary(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "corr-1", ExecutionStatus.RUNNING, UUID.randomUUID(), 1, null, null, List.of(), null,
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        ArgumentCaptor<RejectedEvent> captor = ArgumentCaptor.forClass(RejectedEvent.class);
        verify(rejectedEventRepository).insert(captor.capture());
        assertThat(captor.getValue().reasonCode()).isEqualTo(RejectedEventReason.NON_TERMINAL_STATUS);
        assertThat(captor.getValue().topic()).isEqualTo("collector.news.execution.completed");
        verifyNoInteractions(jobAttemptRepository, crawlJobRepository, jobFailureHandler);
    }

    @Test
    void unknownExecutionIdWritesRejectedEvent() {
        UUID executionId = UUID.randomUUID();
        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(true);
        when(jobAttemptRepository.findByExecutionId(executionId)).thenReturn(Optional.empty());
        NewsExecutionSummary summary = new NewsExecutionSummary(executionId, UUID.randomUUID(), UUID.randomUUID(),
                "corr-1", ExecutionStatus.SUCCEEDED, UUID.randomUUID(), 1, null, null, List.of(), null,
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        ArgumentCaptor<RejectedEvent> captor = ArgumentCaptor.forClass(RejectedEvent.class);
        verify(rejectedEventRepository).insert(captor.capture());
        assertThat(captor.getValue().reasonCode()).isEqualTo(RejectedEventReason.UNKNOWN_EXECUTION);
        verifyNoInteractions(crawlJobRepository, jobFailureHandler);
    }

    @Test
    void staleAttemptWritesRejectedEvent() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        when(consumedEventRepository.recordIfNew(any(), any())).thenReturn(true);
        when(jobAttemptRepository.findByExecutionId(executionId))
                .thenReturn(Optional.of(attempt(executionId, jobId, AttemptStatus.SUCCEEDED)));
        NewsExecutionSummary summary = new NewsExecutionSummary(executionId, jobId, UUID.randomUUID(),
                "corr-1", ExecutionStatus.SUCCEEDED, UUID.randomUUID(), 1, null, null, List.of(), null,
                Instant.now(), "crawler-service/test");

        service.apply(completedEvent(summary));

        ArgumentCaptor<RejectedEvent> captor = ArgumentCaptor.forClass(RejectedEvent.class);
        verify(rejectedEventRepository).insert(captor.capture());
        assertThat(captor.getValue().reasonCode()).isEqualTo(RejectedEventReason.STALE_ATTEMPT);
        verifyNoInteractions(crawlJobRepository, jobFailureHandler);
    }
}
