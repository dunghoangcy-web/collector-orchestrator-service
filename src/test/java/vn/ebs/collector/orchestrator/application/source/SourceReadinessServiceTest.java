package vn.ebs.collector.orchestrator.application.source;

import org.junit.jupiter.api.Test;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SourceReadinessServiceTest {
    private static final Instant NOW = Instant.parse("2026-08-15T00:00:00Z");

    @Test
    void facebookIsReadyFromGlobalPoolWithoutSourceBinding() {
        var fixture = fixture(source(SourceType.SOCIAL_MEDIA, SourceStatus.ACTIVE, CrawlMethod.HEURISTIC_ONLY));
        when(fixture.facebook.availability(NOW))
                .thenReturn(new FacebookAccessReadinessRepository.Availability(1, 1, 1));

        var result = fixture.service.check(fixture.source.id());

        assertThat(result.ready()).isTrue();
        assertThat(result.checks()).allMatch(SourceReadinessService.Check::passed);
    }

    @Test
    void facebookReportsMissingAuthenticatedSessionAndCapacity() {
        var fixture = fixture(source(SourceType.SOCIAL_MEDIA, SourceStatus.ACTIVE, CrawlMethod.HEURISTIC_ONLY));
        when(fixture.facebook.availability(NOW))
                .thenReturn(new FacebookAccessReadinessRepository.Availability(1, 0, 0));

        var result = fixture.service.check(fixture.source.id());

        assertThat(result.ready()).isFalse();
        assertThat(result.checks()).filteredOn(check -> !check.passed()).extracting(SourceReadinessService.Check::code)
                .containsExactly("FACEBOOK_SESSION_AUTHENTICATED", "FACEBOOK_CAPACITY_AVAILABLE");
    }

    @Test
    void newsUsingRulesRequiresAnActiveSiteProfile() {
        var fixture = fixture(source(SourceType.NEWS_SITE, SourceStatus.ACTIVE, CrawlMethod.SITE_PROFILE_RULE));
        when(fixture.siteProfiles.findActiveProfile(fixture.source.id())).thenReturn(Optional.empty());

        var result = fixture.service.check(fixture.source.id());

        assertThat(result.ready()).isFalse();
        assertThat(result.checks()).anySatisfy(check -> {
            assertThat(check.code()).isEqualTo("SITE_PROFILE_AVAILABLE");
            assertThat(check.passed()).isFalse();
        });
    }

    @Test
    void newsReportsBlockedWhenSiteProfileServiceIsUnavailable() {
        var fixture = fixture(source(SourceType.NEWS_SITE, SourceStatus.ACTIVE, CrawlMethod.SITE_PROFILE_RULE));
        when(fixture.siteProfiles.findActiveProfile(fixture.source.id())).thenThrow(
                new OrchestratorException(OrchestratorErrorCode.PROFILE_CATALOG_UNAVAILABLE, "Crawler unavailable"));

        var result = fixture.service.check(fixture.source.id());

        assertThat(result.ready()).isFalse();
        assertThat(result.checks()).anySatisfy(check -> {
            assertThat(check.code()).isEqualTo("SITE_PROFILE_AVAILABLE");
            assertThat(check.passed()).isFalse();
            assertThat(check.message()).isEqualTo("Không thể kiểm tra cấu hình mẫu trang lúc này");
        });
    }

    private static Fixture fixture(Source source) {
        SourceRepository sources = mock(SourceRepository.class);
        SiteProfileCatalog siteProfiles = mock(SiteProfileCatalog.class);
        FacebookAccessReadinessRepository facebook = mock(FacebookAccessReadinessRepository.class);
        when(sources.findById(source.id())).thenReturn(Optional.of(source));
        var service = new SourceReadinessService(sources, siteProfiles, facebook,
                Clock.fixed(NOW, ZoneOffset.UTC));
        return new Fixture(source, siteProfiles, facebook, service);
    }

    private static Source source(SourceType type, SourceStatus status, CrawlMethod method) {
        UUID id = UUID.randomUUID();
        String url = type == SourceType.SOCIAL_MEDIA ? "https://facebook.com/example" : "https://example.com";
        String domain = type == SourceType.SOCIAL_MEDIA ? "facebook.com" : "example.com";
        return new Source(id, "Test", type, url, List.of(domain), status, method, true, false,
                null, 5, 20, 0, 5, NOW, NOW);
    }

    private record Fixture(Source source, SiteProfileCatalog siteProfiles,
                           FacebookAccessReadinessRepository facebook, SourceReadinessService service) {}
}
