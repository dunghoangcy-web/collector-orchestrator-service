package vn.ebs.collector.orchestrator.application.job;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class StuckAttemptProcessorTest {

    @Mock
    private JobAttemptRepository jobAttemptRepository;
    @Mock
    private CrawlJobRepository crawlJobRepository;
    @Mock
    private JobFailureHandler jobFailureHandler;

    private StuckAttemptProcessor processor;

    @BeforeEach
    void setUp() {
        OrchestratorProperties properties = new OrchestratorProperties(
                "collector.news.execution.requested", "collector.news.execution.completed",
                "collector.news.execution.requested.dlq", "http://localhost:8070",
                20, 2000, 50, 1000, 900, 3, 30, 900, 20, 5000, 30, 25000);
        processor = new StuckAttemptProcessor(jobAttemptRepository, crawlJobRepository, jobFailureHandler, properties);
    }

    private JobAttempt timedOutAttempt(UUID executionId, UUID jobId) {
        return new JobAttempt(executionId, jobId, 1, UUID.randomUUID(), CollectorRoute.CRAWLER_NEWS,
                UUID.randomUUID(), 1, "corr-1", "{}", AttemptStatus.TIMED_OUT, null, null, null, null,
                true, null, null, Instant.now().minusSeconds(60), Instant.now().minusSeconds(900),
                Instant.now(), Instant.now());
    }

    private CrawlJob job(UUID jobId, UUID sourceId, CrawlJobStatus status) {
        return new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, status, 5, null, null, null, 900, "corr-1", null,
                1, 3, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), Instant.now(), null, Instant.now(), Instant.now());
    }

    @Test
    void returnsFalseWhenNothingClaimed() {
        when(jobAttemptRepository.claimOneTimedOut(30L)).thenReturn(Optional.empty());

        boolean result = processor.processOne();

        assertThat(result).isFalse();
        verifyNoInteractions(crawlJobRepository, jobFailureHandler);
    }

    @Test
    void claimsAndHandlesFailureOnRetryableSyntheticCode() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        JobAttempt claimed = timedOutAttempt(executionId, jobId);
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.RUNNING);

        when(jobAttemptRepository.claimOneTimedOut(30L)).thenReturn(Optional.of(claimed));
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(job));

        boolean result = processor.processOne();

        assertThat(result).isTrue();
        verify(jobAttemptRepository).applySummary(eq(executionId), eq(AttemptStatus.TIMED_OUT), eq("{}"),
                isNull(), eq("ATTEMPT_TIMED_OUT"), any(String.class), eq(true), isNull(), isNull(), any(Instant.class));
        verify(jobFailureHandler).handleFailure(eq(job), eq(executionId), eq("corr-1"), eq(ExecutionOutcome.zero()),
                eq("ATTEMPT_TIMED_OUT"), any(String.class), eq(true), isNull(), eq(false));
    }

    @Test
    void skipsAlreadyTerminalJobButStillMarksTheAttempt() {
        UUID executionId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        JobAttempt claimed = timedOutAttempt(executionId, jobId);
        CrawlJob job = job(jobId, sourceId, CrawlJobStatus.DEAD_LETTERED);

        when(jobAttemptRepository.claimOneTimedOut(30L)).thenReturn(Optional.of(claimed));
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(job));

        boolean result = processor.processOne();

        assertThat(result).isTrue();
        verify(jobAttemptRepository).applySummary(eq(executionId), eq(AttemptStatus.TIMED_OUT), eq("{}"),
                isNull(), eq("ATTEMPT_TIMED_OUT"), any(String.class), eq(true), isNull(), isNull(), any(Instant.class));
        verifyNoInteractions(jobFailureHandler);
    }
}
