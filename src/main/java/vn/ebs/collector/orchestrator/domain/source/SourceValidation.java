package vn.ebs.collector.orchestrator.domain.source;

import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;

/** Runs on the fully merged candidate state, not just a partial patch — see Phase 2 plan D5. */
public final class SourceValidation {

    private SourceValidation() {
    }

    public static void validate(Source candidate) {
        validateBaseUrl(candidate.baseUrl());
        validateFacebookRule(candidate);
        validateAllowedDomains(candidate.allowedDomains());
        validateRanges(candidate);
    }

    private static void validateBaseUrl(String baseUrl) {
        URI uri;
        try {
            uri = new URI(baseUrl);
        } catch (URISyntaxException | NullPointerException e) {
            throw error("base_url không hợp lệ: " + baseUrl);
        }
        String scheme = uri.getScheme();
        if (scheme == null || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))) {
            throw error("base_url phải có scheme http hoặc https: " + baseUrl);
        }
        if (uri.getHost() == null) {
            throw error("base_url phải có host hợp lệ: " + baseUrl);
        }
    }

    /**
     * Rejects at create/update time instead of silently coercing type/allowed_domains like
     * demo-app did — confirmed in Phase 1: catching operator mistakes early matters more than
     * preserving the old auto-correct behavior.
     */
    private static void validateFacebookRule(Source candidate) {
        if (!candidate.isFacebookHost()) {
            return;
        }
        boolean typeOk = candidate.sourceType() == SourceType.SOCIAL_MEDIA;
        boolean domainsOk = candidate.allowedDomains() != null
                && candidate.allowedDomains().equals(List.of("facebook.com"));
        if (!typeOk || !domainsOk) {
            throw error("Source có base_url thuộc facebook.com phải có source_type=SOCIAL_MEDIA "
                    + "và allowed_domains=[\"facebook.com\"]");
        }
    }

    private static void validateAllowedDomains(List<String> allowedDomains) {
        if (allowedDomains == null || allowedDomains.isEmpty()) {
            throw error("allowed_domains không được rỗng");
        }
        if (allowedDomains.stream().anyMatch(domain -> domain == null || domain.isBlank())) {
            throw error("allowed_domains không được chứa giá trị rỗng");
        }
    }

    private static void validateRanges(Source candidate) {
        if (candidate.defaultPriority() < 1 || candidate.defaultPriority() > 10) {
            throw error("default_priority phải trong khoảng 1-10");
        }
        if (candidate.defaultMaxItems() < 1 || candidate.defaultMaxItems() > 2000) {
            throw error("default_max_items phải trong khoảng 1-2000");
        }
        if (candidate.failureThreshold() < 1 || candidate.failureThreshold() > 100) {
            throw error("failure_threshold phải trong khoảng 1-100");
        }
    }

    private static OrchestratorException error(String message) {
        return new OrchestratorException(OrchestratorErrorCode.VALIDATION_ERROR, message);
    }
}
