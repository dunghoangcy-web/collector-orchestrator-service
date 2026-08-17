package vn.ebs.collector.orchestrator.application.source;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceStatusHistoryRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceStatusHistory;
import vn.ebs.collector.orchestrator.domain.source.SourceType;
import vn.ebs.collector.orchestrator.domain.source.StatusChangeReason;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SourceLifecycleServiceTest {

    @Mock
    private SourceRepository sourceRepository;
    @Mock
    private SourceStatusHistoryRepository statusHistoryRepository;
    @Mock
    private SiteProfileCatalog siteProfileCatalog;

    private SourceLifecycleService service;

    @BeforeEach
    void setUp() {
        service = new SourceLifecycleService(sourceRepository, statusHistoryRepository, siteProfileCatalog);
    }

    private Source source(UUID id, SourceStatus status, int consecutiveFailures) {
        return new Source(id, "Test", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), status, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 5, 20, consecutiveFailures, 5, Instant.now(), Instant.now());
    }

    private Source source(UUID id, SourceStatus status, SourceType type, CrawlMethod method) {
        return new Source(id, "Test", type, "https://example.com", List.of("example.com"), status, method,
                true, false, null, 5, 20, 0, 5, Instant.now(), Instant.now());
    }

    @Test
    void activateRequiresAnActiveSiteProfile() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.findByIdForUpdate(id)).thenReturn(Optional.of(source(id, SourceStatus.DRAFT, 0)));
        when(siteProfileCatalog.findActiveProfile(id)).thenReturn(Optional.empty());

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.activate(id, "tester", null))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.NO_ACTIVE_SITE_PROFILE));

        verify(sourceRepository, never()).updateStatus(any(), any(), anyBoolean());
    }

    @Test
    void activateSocialSourceDoesNotRequireNewsSiteProfile() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.findByIdForUpdate(id)).thenReturn(Optional.of(
                source(id, SourceStatus.DRAFT, SourceType.SOCIAL_MEDIA, CrawlMethod.SITE_PROFILE_RULE)));
        when(sourceRepository.updateStatus(id, SourceStatus.ACTIVE, true)).thenReturn(
                source(id, SourceStatus.ACTIVE, SourceType.SOCIAL_MEDIA, CrawlMethod.SITE_PROFILE_RULE));

        service.activate(id, "tester", null);

        verify(siteProfileCatalog, never()).findActiveProfile(any());
        verify(sourceRepository).updateStatus(id, SourceStatus.ACTIVE, true);
    }

    @Test
    void activateHeuristicNewsSourceDoesNotRequireSiteProfile() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.findByIdForUpdate(id)).thenReturn(Optional.of(
                source(id, SourceStatus.DRAFT, SourceType.NEWS_SITE, CrawlMethod.HEURISTIC_ONLY)));
        when(sourceRepository.updateStatus(id, SourceStatus.ACTIVE, true)).thenReturn(
                source(id, SourceStatus.ACTIVE, SourceType.NEWS_SITE, CrawlMethod.HEURISTIC_ONLY));

        service.activate(id, "tester", null);

        verify(siteProfileCatalog, never()).findActiveProfile(any());
    }

    @Test
    void activateFromErrorResetsFailureCounterAndRecordsHistory() {
        UUID id = UUID.randomUUID();
        Source current = source(id, SourceStatus.ERROR, 5);
        when(sourceRepository.findByIdForUpdate(id)).thenReturn(Optional.of(current));
        when(siteProfileCatalog.findActiveProfile(id))
                .thenReturn(Optional.of(new SiteProfileCatalog.ActiveSiteProfile(UUID.randomUUID(), 1)));
        when(sourceRepository.updateStatus(id, SourceStatus.ACTIVE, true))
                .thenReturn(source(id, SourceStatus.ACTIVE, 0));

        service.activate(id, "tester", "note");

        verify(sourceRepository).updateStatus(id, SourceStatus.ACTIVE, true);
        ArgumentCaptor<SourceStatusHistory> captor = ArgumentCaptor.forClass(SourceStatusHistory.class);
        verify(statusHistoryRepository).insert(captor.capture());
        assertThat(captor.getValue().fromStatus()).isEqualTo(SourceStatus.ERROR);
        assertThat(captor.getValue().toStatus()).isEqualTo(SourceStatus.ACTIVE);
        assertThat(captor.getValue().reason()).isEqualTo(StatusChangeReason.MANUAL);
    }

    @Test
    void pauseFromDraftIsRejectedBeforeCallingSiteProfileCatalog() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.findByIdForUpdate(id)).thenReturn(Optional.of(source(id, SourceStatus.DRAFT, 0)));

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.pause(id, "tester", null))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.INVALID_STATE_TRANSITION));

        verify(siteProfileCatalog, never()).findActiveProfile(any());
    }

    @Test
    void activateOnUnknownSourceThrowsNotFound() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.findByIdForUpdate(id)).thenReturn(Optional.empty());

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.activate(id, "tester", null))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.SOURCE_NOT_FOUND));
    }

    @Test
    void applyJobOutcomeEscalatesToErrorWhenThresholdReached() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.incrementFailureCounter(id)).thenReturn(Optional.of(source(id, SourceStatus.ACTIVE, 5)));

        service.applyJobOutcome(id, CrawlJobStatus.FAILED, 0);

        verify(sourceRepository).updateStatus(id, SourceStatus.ERROR, false);
        ArgumentCaptor<SourceStatusHistory> captor = ArgumentCaptor.forClass(SourceStatusHistory.class);
        verify(statusHistoryRepository).insert(captor.capture());
        assertThat(captor.getValue().reason()).isEqualTo(StatusChangeReason.FAILURE_THRESHOLD);
        assertThat(captor.getValue().actor()).isEqualTo("system:collector-orchestrator");
    }

    @Test
    void applyJobOutcomeDoesNotEscalateBelowThreshold() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.incrementFailureCounter(id)).thenReturn(Optional.of(source(id, SourceStatus.ACTIVE, 4)));

        service.applyJobOutcome(id, CrawlJobStatus.FAILED, 0);

        verify(sourceRepository, never()).updateStatus(any(), any(), anyBoolean());
        verify(statusHistoryRepository, never()).insert(any());
    }

    @Test
    void applyJobOutcomeResetsOnRecovery() {
        UUID id = UUID.randomUUID();

        service.applyJobOutcome(id, CrawlJobStatus.COMPLETED, 0);

        verify(sourceRepository).resetFailureCounter(id);
        verify(sourceRepository, never()).incrementFailureCounter(any());
    }

    @Test
    void applyJobOutcomeIgnoresCancelled() {
        UUID id = UUID.randomUUID();

        service.applyJobOutcome(id, CrawlJobStatus.CANCELLED, 0);

        verify(sourceRepository, never()).incrementFailureCounter(any());
        verify(sourceRepository, never()).resetFailureCounter(any());
    }
}
