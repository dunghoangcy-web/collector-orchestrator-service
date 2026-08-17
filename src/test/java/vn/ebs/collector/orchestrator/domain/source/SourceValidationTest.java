package vn.ebs.collector.orchestrator.domain.source;

import org.junit.jupiter.api.Test;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SourceValidationTest {

    private Source source(String baseUrl, SourceType type, List<String> domains) {
        return new Source(null, "Test", type, baseUrl, domains, SourceStatus.DRAFT,
                CrawlMethod.SITE_PROFILE_RULE, true, false, null, 5, 20, 0, 5, null, null);
    }

    @Test
    void rejectsFacebookHostWithWrongType() {
        Source candidate = source("https://www.facebook.com/abc", SourceType.NEWS_SITE, List.of("facebook.com"));
        assertThatThrownBy(() -> SourceValidation.validate(candidate)).isInstanceOf(OrchestratorException.class);
    }

    @Test
    void acceptsFacebookHostWithCorrectTypeAndDomains() {
        Source candidate = source("https://www.facebook.com/abc", SourceType.SOCIAL_MEDIA, List.of("facebook.com"));
        assertThatCode(() -> SourceValidation.validate(candidate)).doesNotThrowAnyException();
    }

    @Test
    void rejectsFacebookHostWithExtraAllowedDomain() {
        Source candidate = source("https://www.facebook.com/abc", SourceType.SOCIAL_MEDIA,
                List.of("facebook.com", "fb.com"));
        assertThatThrownBy(() -> SourceValidation.validate(candidate)).isInstanceOf(OrchestratorException.class);
    }

    @Test
    void doesNotFalsePositiveOnUnrelatedHostWithFacebookInQueryString() {
        // Regression for the old contains("facebook.com") substring match.
        Source candidate = source("https://evil.com/?ref=facebook.com", SourceType.NEWS_SITE, List.of("evil.com"));
        assertThatCode(() -> SourceValidation.validate(candidate)).doesNotThrowAnyException();
    }

    @Test
    void rejectsInvalidUrlScheme() {
        Source candidate = source("ftp://example.com/feed", SourceType.NEWS_SITE, List.of("example.com"));
        assertThatThrownBy(() -> SourceValidation.validate(candidate)).isInstanceOf(OrchestratorException.class);
    }

    @Test
    void rejectsMalformedUrl() {
        Source candidate = source("not-a-url", SourceType.NEWS_SITE, List.of("example.com"));
        assertThatThrownBy(() -> SourceValidation.validate(candidate)).isInstanceOf(OrchestratorException.class);
    }

    @Test
    void rejectsEmptyAllowedDomains() {
        Source candidate = source("https://example.com", SourceType.NEWS_SITE, List.of());
        assertThatThrownBy(() -> SourceValidation.validate(candidate)).isInstanceOf(OrchestratorException.class);
    }

    @Test
    void rejectsOutOfRangePriority() {
        Source candidate = new Source(null, "Test", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), SourceStatus.DRAFT, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 99, 20, 0, 5, null, null);
        assertThatThrownBy(() -> SourceValidation.validate(candidate)).isInstanceOf(OrchestratorException.class);
    }

    @Test
    void rejectsOutOfRangeFailureThreshold() {
        Source candidate = new Source(null, "Test", SourceType.NEWS_SITE, "https://example.com",
                List.of("example.com"), SourceStatus.DRAFT, CrawlMethod.SITE_PROFILE_RULE,
                true, false, null, 5, 20, 0, 0, null, null);
        assertThatThrownBy(() -> SourceValidation.validate(candidate)).isInstanceOf(OrchestratorException.class);
    }
}
