package vn.ebs.collector.orchestrator.application.job;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.ApiOperationRepository;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TriggerCrawlJobServiceTest {

    @Mock
    private SourceRepository sourceRepository;
    @Mock
    private CrawlJobRepository crawlJobRepository;
    @Mock
    private ApiOperationRepository apiOperationRepository;

    private TriggerCrawlJobService service;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        OrchestratorProperties properties = new OrchestratorProperties(
                "collector.news.execution.requested", "collector.news.execution.completed",
                "collector.news.execution.requested.dlq", "http://localhost:8070",
                20, 2000, 50, 1000, 1234, 3, 30, 900, 20, 5000, 30, 25000);
        service = new TriggerCrawlJobService(sourceRepository, crawlJobRepository, apiOperationRepository,
                properties, objectMapper);
        lenient().when(apiOperationRepository.find(any(), any())).thenReturn(Optional.empty());
    }

    private Source sourceWithStatus(UUID id, SourceStatus status) {
        return new Source(id, "Test", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), status, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 5, 20, 0, 5, Instant.now(), Instant.now());
    }

    @ParameterizedTest
    @EnumSource(value = SourceStatus.class, names = {"DRAFT", "PAUSED", "ERROR", "DISABLED"})
    void rejectsTriggerForNonActiveSource(SourceStatus status) {
        UUID sourceId = UUID.randomUUID();
        when(sourceRepository.findById(sourceId)).thenReturn(Optional.of(sourceWithStatus(sourceId, status)));

        TriggerCrawlJobCommand command = new TriggerCrawlJobCommand(
                List.of(sourceId), CrawlJobMode.INCREMENTAL, null, null, null, null, null,
                "tester", "corr-1", "idem-1");

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.trigger(command))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.SOURCE_NOT_DISPATCHABLE));

        verify(crawlJobRepository, never()).insert(any());
        verify(apiOperationRepository, never()).insert(any());
    }

    @Test
    void triggersJobForActiveSource() {
        UUID sourceId = UUID.randomUUID();
        Source source = sourceWithStatus(sourceId, SourceStatus.ACTIVE);
        when(sourceRepository.findById(sourceId)).thenReturn(Optional.of(source));
        CrawlJob inserted = new CrawlJob(UUID.randomUUID(), sourceId, CrawlJobType.MANUAL,
                CollectorRoute.CRAWLER_NEWS, CrawlJobMode.INCREMENTAL, CrawlJobStatus.QUEUED, 5, null, null, null,
                900, "corr-1", "tester", 0, 3, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, Instant.now(), Instant.now());
        when(crawlJobRepository.insert(any())).thenReturn(inserted);

        TriggerCrawlJobCommand command = new TriggerCrawlJobCommand(
                List.of(sourceId), CrawlJobMode.INCREMENTAL, null, null, null, null, null,
                "tester", "corr-1", "idem-1");

        TriggerResult result = service.trigger(command);

        assertThat(result.jobs()).hasSize(1);
        verify(apiOperationRepository).insert(any());

        org.mockito.ArgumentCaptor<CrawlJob> captor = org.mockito.ArgumentCaptor.forClass(CrawlJob.class);
        verify(crawlJobRepository).insert(captor.capture());
        // Bug fix: no longer hardcoded max_attempts=1 / deadline_seconds=900 literals — both must
        // come from OrchestratorProperties so operators can actually configure them.
        assertThat(captor.getValue().maxAttempts()).isEqualTo(3);
        assertThat(captor.getValue().deadlineSeconds()).isEqualTo(1234);
    }

    @Test
    void multiSourceTriggerRejectsBeforeInsertingAnyJobWhenAnySourceIsNotActive() {
        UUID pausedId = UUID.randomUUID();
        UUID activeId = UUID.randomUUID();
        when(sourceRepository.findById(pausedId)).thenReturn(Optional.of(sourceWithStatus(pausedId, SourceStatus.PAUSED)));

        TriggerCrawlJobCommand command = new TriggerCrawlJobCommand(
                List.of(pausedId, activeId), CrawlJobMode.INCREMENTAL, null, null, null, null, null,
                "tester", "corr-1", "idem-1");

        assertThatExceptionOfType(OrchestratorException.class).isThrownBy(() -> service.trigger(command));

        verify(crawlJobRepository, never()).insert(any());
        verify(apiOperationRepository, never()).insert(any());
    }
}
