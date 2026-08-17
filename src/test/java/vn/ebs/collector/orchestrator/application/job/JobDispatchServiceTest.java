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
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.application.port.out.OutboxRepository;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;
import vn.ebs.collector.orchestrator.domain.outbox.OutboxEvent;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobDispatchServiceTest {

    @Mock
    private CrawlJobRepository crawlJobRepository;
    @Mock
    private JobAttemptRepository jobAttemptRepository;
    @Mock
    private SourceRepository sourceRepository;
    @Mock
    private SourceCursorRepository sourceCursorRepository;
    @Mock
    private OutboxRepository outboxRepository;
    @Mock
    private SiteProfileCatalog siteProfileCatalog;
    @Mock
    private JobFailureHandler jobFailureHandler;

    private JobDispatchService service;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        OrchestratorProperties properties = new OrchestratorProperties(
                "collector.news.execution.requested", "collector.news.execution.completed",
                "collector.news.execution.requested.dlq", "http://localhost:8070",
                20, 2000, 50, 1000, 900, 3, 30, 900, 20, 5000, 30, 25000);
        service = new JobDispatchService(crawlJobRepository, jobAttemptRepository, sourceRepository,
                sourceCursorRepository, outboxRepository, siteProfileCatalog,
                new NewsExecutionRequestFactory(), jobFailureHandler, objectMapper, properties);
    }

    @Test
    void outboxPartitionKeyMustEqualSourceId() {
        UUID sourceId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        Source source = new Source(sourceId, "Test source", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), SourceStatus.ACTIVE, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 5, 20, 0, 5, Instant.now(), Instant.now());
        CrawlJob job = new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, CrawlJobStatus.DISPATCHED, 5, null, null, null, 900,
                "corr-1", null, 0, 1, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());

        when(crawlJobRepository.claimForDispatch(anyInt())).thenReturn(List.of(job));
        when(sourceRepository.findById(sourceId)).thenReturn(Optional.of(source));
        when(siteProfileCatalog.findActiveProfile(sourceId))
                .thenReturn(Optional.of(new SiteProfileCatalog.ActiveSiteProfile(UUID.randomUUID(), 1)));
        when(sourceCursorRepository.find(eq(sourceId), any(String.class))).thenReturn(Optional.empty());
        when(jobAttemptRepository.findByJobId(jobId)).thenReturn(List.of());

        int dispatched = service.dispatchOnce();

        assertThat(dispatched).isEqualTo(1);
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).insert(captor.capture());
        assertThat(captor.getValue().partitionKey()).isEqualTo(sourceId.toString());
        assertThat(captor.getValue().topic()).isEqualTo("collector.news.execution.requested");
        assertThat(captor.getValue().eventType()).isEqualTo("collector.news.execution.requested");
    }

    @Test
    void missingActiveSiteProfileDefersJobWithoutConsumingAnAttempt() {
        UUID sourceId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        CrawlJob job = new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, CrawlJobStatus.DISPATCHED, 5, null, null, null, 900,
                "corr-1", null, 0, 1, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());
        Source source = new Source(sourceId, "Test source", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), SourceStatus.ACTIVE, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 5, 20, 0, 5, Instant.now(), Instant.now());

        when(crawlJobRepository.claimForDispatch(anyInt())).thenReturn(List.of(job));
        when(sourceRepository.findById(sourceId)).thenReturn(Optional.of(source));
        when(siteProfileCatalog.findActiveProfile(sourceId)).thenReturn(Optional.empty());

        service.dispatchOnce();

        verify(crawlJobRepository).deferAfterDispatchFailure(eq(jobId), eq("NO_ACTIVE_SITE_PROFILE"),
                any(String.class), any());
        verify(outboxRepository, org.mockito.Mockito.never()).insert(any());
        verify(jobAttemptRepository, org.mockito.Mockito.never()).insert(any());
    }

    @Test
    void deferBudgetExhaustedGivesUpInsteadOfDeferringForever() {
        UUID sourceId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        // deferCount=20 == dispatchDeferMaxCount(20) configured above -> +1 exceeds the threshold.
        CrawlJob job = new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, CrawlJobStatus.DISPATCHED, 5, null, null, null, 900,
                "corr-1", null, 0, 1, 20, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());

        when(crawlJobRepository.claimForDispatch(anyInt())).thenReturn(List.of(job));
        when(sourceRepository.findById(sourceId)).thenReturn(Optional.empty());

        service.dispatchOnce();

        verify(jobFailureHandler).giveUp(eq(job), org.mockito.ArgumentMatchers.isNull(), eq("corr-1"),
                eq(GiveUpReason.DISPATCH_UNRESOLVABLE), eq("SOURCE_NOT_FOUND"), any(String.class));
        verify(crawlJobRepository, org.mockito.Mockito.never()).deferAfterDispatchFailure(any(), any(), any(), any());
    }

    @Test
    void sweepRequeuesOrphanedDispatchUnderAttemptBudget() {
        UUID sourceId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        CrawlJob orphaned = new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, CrawlJobStatus.DISPATCHED, 5, null, null, null, 900,
                "corr-1", null, 1, 3, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());
        when(crawlJobRepository.findOrphanedDispatches(any())).thenReturn(List.of(orphaned));

        service.sweepOrphanedDispatches();

        verify(crawlJobRepository).requeueForRetry(eq(jobId), eq("ORPHANED_DISPATCH"), any(String.class), any());
        verify(jobFailureHandler, org.mockito.Mockito.never()).giveUp(any(), any(), any(), any(), any(), any());
    }

    @Test
    void sweepGivesUpOrphanedDispatchOverAttemptBudget() {
        UUID sourceId = UUID.randomUUID();
        UUID jobId = UUID.randomUUID();
        CrawlJob orphaned = new CrawlJob(jobId, sourceId, CrawlJobType.MANUAL, CollectorRoute.CRAWLER_NEWS,
                CrawlJobMode.INCREMENTAL, CrawlJobStatus.DISPATCHED, 5, null, null, null, 900,
                "corr-1", null, 3, 3, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());
        when(crawlJobRepository.findOrphanedDispatches(any())).thenReturn(List.of(orphaned));

        service.sweepOrphanedDispatches();

        verify(jobFailureHandler).giveUp(eq(orphaned), org.mockito.ArgumentMatchers.isNull(), eq("corr-1"),
                eq(GiveUpReason.RETRY_BUDGET_EXHAUSTED), eq("ORPHANED_DISPATCH"), any(String.class));
        verify(crawlJobRepository, org.mockito.Mockito.never()).requeueForRetry(any(), any(), any(), any());
    }
}
