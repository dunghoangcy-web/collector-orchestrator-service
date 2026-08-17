package vn.ebs.collector.orchestrator.application.job;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobDeadLetterRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DeadLetterServiceTest {

    @Mock
    private JobDeadLetterRepository jobDeadLetterRepository;
    @Mock
    private CrawlJobRepository crawlJobRepository;
    @Mock
    private SourceRepository sourceRepository;
    @Mock
    private SourceCursorRepository sourceCursorRepository;

    private DeadLetterService service;

    @BeforeEach
    void setUp() {
        service = new DeadLetterService(jobDeadLetterRepository, crawlJobRepository, sourceRepository, sourceCursorRepository);
    }

    private JobDeadLetter entry(UUID id, UUID jobId, UUID sourceId, DeadLetterStatus status) {
        return new JobDeadLetter(id, jobId, sourceId, CollectorRoute.CRAWLER_NEWS, GiveUpReason.NON_RETRYABLE_ERROR,
                "ROBOTS_BLOCKED", "chặn bởi robots.txt", 2, UUID.randomUUID(), "corr-original", null,
                status, null, null, null, null, Instant.now(), Instant.now());
    }

    private CrawlJob originalJob(UUID jobId, UUID sourceId) {
        return new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, CrawlJobStatus.DEAD_LETTERED, 5, 20, null, null, 900,
                "corr-original", "tester", 3, 3, 0, Instant.now(), 0, 0, 0, 0, 0,
                "ROBOTS_BLOCKED", "chặn bởi robots.txt", Instant.now(), Instant.now(), Instant.now(),
                Instant.now(), Instant.now());
    }

    private Source source(UUID id, SourceStatus status) {
        return new Source(id, "Test source", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), status, CrawlMethod.SITE_PROFILE_RULE, true, false, null,
                5, 20, 0, 5, Instant.now(), Instant.now());
    }

    @Test
    void redriveCreatesANewJobIdAndPreservesCorrelationId() {
        UUID dlqId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        JobDeadLetter dlqEntry = entry(dlqId, jobId, sourceId, DeadLetterStatus.OPEN);
        CrawlJob original = originalJob(jobId, sourceId);
        UUID newJobId = UUID.randomUUID();
        CrawlJob inserted = new CrawlJob(newJobId, sourceId, CrawlJobType.RETRY, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, CrawlJobStatus.QUEUED, 5, 20, null, null, 900,
                "corr-original", "operator-1", 0, 3, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());

        when(jobDeadLetterRepository.findById(dlqId)).thenReturn(Optional.of(dlqEntry));
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(original));
        when(sourceRepository.findById(sourceId)).thenReturn(Optional.of(source(sourceId, SourceStatus.ACTIVE)));
        when(crawlJobRepository.insert(any())).thenReturn(inserted);

        CrawlJob result = service.redrive(dlqId, null, null, null, false, "operator-1", "retry it");

        assertThat(result.jobId()).isEqualTo(newJobId).isNotEqualTo(jobId);

        ArgumentCaptor<CrawlJob> draftCaptor = ArgumentCaptor.forClass(CrawlJob.class);
        verify(crawlJobRepository).insert(draftCaptor.capture());
        CrawlJob draft = draftCaptor.getValue();
        assertThat(draft.jobId()).isNull();
        assertThat(draft.jobType()).isEqualTo(CrawlJobType.RETRY);
        assertThat(draft.correlationId()).isEqualTo("corr-original");
        assertThat(draft.status()).isEqualTo(CrawlJobStatus.QUEUED);
        assertThat(draft.attemptCount()).isZero();

        verify(sourceCursorRepository, never()).delete(any(), any());
        verify(jobDeadLetterRepository).markRedriven(eq(dlqId), eq(newJobId), eq("operator-1"), eq("retry it"), any(Instant.class));
    }

    @Test
    void redriveOnNonActiveSourceThrowsSourceNotDispatchable() {
        UUID dlqId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        when(jobDeadLetterRepository.findById(dlqId)).thenReturn(Optional.of(entry(dlqId, jobId, sourceId, DeadLetterStatus.OPEN)));
        when(crawlJobRepository.findById(jobId)).thenReturn(Optional.of(originalJob(jobId, sourceId)));
        when(sourceRepository.findById(sourceId)).thenReturn(Optional.of(source(sourceId, SourceStatus.PAUSED)));

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.redrive(dlqId, null, null, null, false, "operator-1", null))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.SOURCE_NOT_DISPATCHABLE));

        verify(crawlJobRepository, never()).insert(any());
        verify(jobDeadLetterRepository, never()).markRedriven(any(), any(), any(), any(), any());
    }

    @Test
    void redriveOnNonOpenEntryThrowsDeadLetterNotOpen() {
        UUID dlqId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        when(jobDeadLetterRepository.findById(dlqId)).thenReturn(Optional.of(entry(dlqId, jobId, sourceId, DeadLetterStatus.REDRIVEN)));

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.redrive(dlqId, null, null, null, false, "operator-1", null))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.DEAD_LETTER_NOT_OPEN));

        verify(crawlJobRepository, never()).findById(any());
        verify(sourceRepository, never()).findById(any());
    }

    @Test
    void dismissOnNonOpenEntryThrowsDeadLetterNotOpen() {
        UUID dlqId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        when(jobDeadLetterRepository.findById(dlqId)).thenReturn(Optional.of(entry(dlqId, jobId, sourceId, DeadLetterStatus.DISMISSED)));

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.dismiss(dlqId, "operator-1", null))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.DEAD_LETTER_NOT_OPEN));

        verify(jobDeadLetterRepository, never()).markDismissed(any(), any(), any(), any());
    }

    @Test
    void dismissHappyPath() {
        UUID dlqId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        UUID sourceId = UUID.randomUUID();
        JobDeadLetter openEntry = entry(dlqId, jobId, sourceId, DeadLetterStatus.OPEN);
        JobDeadLetter dismissed = entry(dlqId, jobId, sourceId, DeadLetterStatus.DISMISSED);
        when(jobDeadLetterRepository.findById(dlqId)).thenReturn(Optional.of(openEntry));
        when(jobDeadLetterRepository.markDismissed(eq(dlqId), eq("operator-1"), eq("not actionable"), any(Instant.class)))
                .thenReturn(dismissed);

        JobDeadLetter result = service.dismiss(dlqId, "operator-1", "not actionable");

        assertThat(result.status()).isEqualTo(DeadLetterStatus.DISMISSED);
        verify(jobDeadLetterRepository).markDismissed(eq(dlqId), eq("operator-1"), eq("not actionable"), any(Instant.class));
    }
}
