package vn.ebs.collector.orchestrator.application.source;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceStatusHistoryRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SourceRegistryServiceTest {

    @Mock
    private SourceRepository sourceRepository;
    @Mock
    private SourceStatusHistoryRepository statusHistoryRepository;

    private SourceRegistryService service;

    @BeforeEach
    void setUp() {
        service = new SourceRegistryService(sourceRepository, statusHistoryRepository);
    }

    @Test
    void createInsertsAGenesisHistoryRow() {
        UUID id = UUID.randomUUID();
        Source persisted = new Source(id, "Test", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), SourceStatus.DRAFT, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 5, 20, 0, 5, Instant.now(), Instant.now());
        when(sourceRepository.insert(any())).thenReturn(persisted);

        service.create(new CreateSourceCommand("Test", SourceType.NEWS_SITE,
                "https://example.com", List.of("example.com"), null, null, null, null, null, null));

        ArgumentCaptor<SourceStatusHistory> captor = ArgumentCaptor.forClass(SourceStatusHistory.class);
        verify(statusHistoryRepository).insert(captor.capture());
        assertThat(captor.getValue().fromStatus()).isNull();
        assertThat(captor.getValue().toStatus()).isEqualTo(SourceStatus.DRAFT);
        assertThat(captor.getValue().reason()).isEqualTo(StatusChangeReason.SYSTEM);
    }

    @Test
    void updateValidatesTheMergedStateNotJustThePatch() {
        UUID id = UUID.randomUUID();
        Source current = new Source(id, "FB source", SourceType.SOCIAL_MEDIA, "https://www.facebook.com/x",
                List.of("facebook.com"), SourceStatus.ACTIVE, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 5, 20, 0, 5, Instant.now(), Instant.now());
        when(sourceRepository.findByIdForUpdate(id)).thenReturn(Optional.of(current));

        UpdateSourceCommand patch = new UpdateSourceCommand(
                null, SourceType.NEWS_SITE, null, null, null, null, null, null, null, null, null);

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.update(id, patch))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.VALIDATION_ERROR));
    }

    @Test
    void deleteThrowsNotFoundWhenNoRowMatched() {
        UUID id = UUID.randomUUID();
        when(sourceRepository.deleteById(id)).thenReturn(false);

        assertThatExceptionOfType(OrchestratorException.class)
                .isThrownBy(() -> service.delete(id))
                .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.SOURCE_NOT_FOUND));
    }
}
