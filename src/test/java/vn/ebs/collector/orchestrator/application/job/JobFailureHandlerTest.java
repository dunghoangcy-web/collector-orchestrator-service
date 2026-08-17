package vn.ebs.collector.orchestrator.application.job;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;
import vn.ebs.collector.orchestrator.domain.job.retry.RetryClass;
import vn.ebs.collector.orchestrator.domain.job.retry.RetryClassifier;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobFailureHandlerTest {

    @Mock
    private CrawlJobRepository crawlJobRepository;
    @Mock
    private SourceCursorRepository sourceCursorRepository;
    @Mock
    private SourceLifecycleService sourceLifecycleService;
    @Mock
    private DeadLetterService deadLetterService;
    @Mock
    private RetryClassifier retryClassifier;

    private JobFailureHandler handler;

    @BeforeEach
    void setUp() {
        OrchestratorProperties properties = new OrchestratorProperties(
                "collector.news.execution.requested", "collector.news.execution.completed",
                "collector.news.execution.requested.dlq", "http://localhost:8070",
                20, 2000, 50, 1000, 900, 3, 30, 900, 20, 5000, 30, 25000);
        handler = new JobFailureHandler(crawlJobRepository, sourceCursorRepository, sourceLifecycleService,
                deadLetterService, retryClassifier, properties);
    }

    private CrawlJob job(UUID jobId, UUID sourceId, CrawlJobStatus status, int attemptCount, int maxAttempts) {
        return new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, status, 5, null, null, null, 900, "corr-1", null,
                attemptCount, maxAttempts, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());
    }

    @Test
    void retryableErrorRequeuesWithoutTouchingSourceLifecycle() {
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.DISPATCHED, 1, 3);
        when(retryClassifier.classify("TRANSIENT_ERROR")).thenReturn(RetryClass.ALWAYS_RETRY);

        handler.handleFailure(job, UUID.randomUUID(), "corr-1", ExecutionOutcome.zero(),
                "TRANSIENT_ERROR", "boom", true, null, false);

        verify(crawlJobRepository).requeueForRetry(eq(jobId), eq("TRANSIENT_ERROR"), eq("boom"), any(Duration.class));
        verifyNoInteractions(sourceLifecycleService, deadLetterService);
        verifyNoInteractions(sourceCursorRepository);
    }

    @Test
    void neverRetryErrorDeadLettersAndOpensDlqAndEscalatesSource() {
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        UUID executionId = UUID.randomUUID();
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.DISPATCHED, 1, 3);
        CrawlJob updated = job(jobId, sourceId, CrawlJobStatus.DEAD_LETTERED, 1, 3);
        when(retryClassifier.classify("ROBOTS_BLOCKED")).thenReturn(RetryClass.NEVER_RETRY);
        when(crawlJobRepository.applyAttemptOutcome(eq(jobId), eq(CrawlJobStatus.DEAD_LETTERED),
                any(), anyString(), anyString(), eq(true), any(Instant.class)))
                .thenReturn(Optional.of(updated));

        handler.handleFailure(job, executionId, "corr-1", ExecutionOutcome.zero(),
                "ROBOTS_BLOCKED", "chặn bởi robots.txt", false, null, false);

        ArgumentCaptor<JobDeadLetter> captor = ArgumentCaptor.forClass(JobDeadLetter.class);
        verify(deadLetterService).open(captor.capture());
        JobDeadLetter entry = captor.getValue();
        assertThat(entry.jobId()).isEqualTo(jobId);
        assertThat(entry.sourceId()).isEqualTo(sourceId);
        assertThat(entry.reasonCode()).isEqualTo(GiveUpReason.NON_RETRYABLE_ERROR);
        assertThat(entry.errorCode()).isEqualTo("ROBOTS_BLOCKED");
        assertThat(entry.lastExecutionId()).isEqualTo(executionId);

        verify(sourceLifecycleService).applyJobOutcome(sourceId, CrawlJobStatus.DEAD_LETTERED, 0);
        verify(crawlJobRepository, never()).requeueForRetry(any(), any(), any(), any());
    }

    @Test
    void retryBudgetExhaustedDeadLetters() {
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.DISPATCHED, 3, 3);
        CrawlJob updated = job(jobId, sourceId, CrawlJobStatus.DEAD_LETTERED, 3, 3);
        when(retryClassifier.classify("NAVIGATION_TIMEOUT")).thenReturn(RetryClass.ALWAYS_RETRY);
        when(crawlJobRepository.applyAttemptOutcome(eq(jobId), eq(CrawlJobStatus.DEAD_LETTERED),
                any(), anyString(), anyString(), eq(true), any(Instant.class)))
                .thenReturn(Optional.of(updated));

        handler.handleFailure(job, UUID.randomUUID(), "corr-1", ExecutionOutcome.zero(),
                "NAVIGATION_TIMEOUT", "timeout", true, null, false);

        ArgumentCaptor<JobDeadLetter> captor = ArgumentCaptor.forClass(JobDeadLetter.class);
        verify(deadLetterService).open(captor.capture());
        assertThat(captor.getValue().reasonCode()).isEqualTo(GiveUpReason.RETRY_BUDGET_EXHAUSTED);
        verify(sourceLifecycleService).applyJobOutcome(sourceId, CrawlJobStatus.DEAD_LETTERED, 0);
        verify(crawlJobRepository, never()).requeueForRetry(any(), any(), any(), any());
    }

    @Test
    void staleLocalStateWithCarriedCursorClearsCursorThenRequeues() {
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.DISPATCHED, 1, 3);
        when(retryClassifier.classify("PROFILE_VERSION_MISMATCH")).thenReturn(RetryClass.STALE_LOCAL_STATE);

        handler.handleFailure(job, UUID.randomUUID(), "corr-1", ExecutionOutcome.zero(),
                "PROFILE_VERSION_MISMATCH", "version mismatch", false, null, true);

        verify(sourceCursorRepository).delete(sourceId, SourceCursor.DEFAULT_TARGET_ID);
        verify(crawlJobRepository).requeueForRetry(eq(jobId), eq("PROFILE_VERSION_MISMATCH"),
                eq("version mismatch"), any(Duration.class));
        verifyNoInteractions(sourceLifecycleService, deadLetterService);
    }

    @Test
    void jobAlreadyTerminalIsANoOp() {
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.CANCELLED, 1, 3);

        handler.handleFailure(job, UUID.randomUUID(), "corr-1", ExecutionOutcome.zero(),
                "ANYTHING", "boom", true, null, false);

        verifyNoInteractions(crawlJobRepository, sourceCursorRepository, sourceLifecycleService,
                deadLetterService, retryClassifier);
    }
}
