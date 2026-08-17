package vn.ebs.collector.orchestrator.infrastructure.http;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import org.springframework.web.client.RestClient;

import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

/**
 * Reads the ACTIVE site profile for a source from crawler-service's
 * GET /internal/v1/news/site-profiles?source_id= (finding #1: a hard synchronous
 * dependency in the NEWS dispatch path that isn't documented anywhere else).
 */
@Component
public class CrawlerSiteProfileClient implements SiteProfileCatalog {

    private static final String ACTIVE_STATUS = "ACTIVE";

    private final RestClient restClient;

    public CrawlerSiteProfileClient(RestClient crawlerRestClient) {
        this.restClient = crawlerRestClient;
    }

    @Override
    public Optional<ActiveSiteProfile> findActiveProfile(UUID sourceId) {
        SiteProfileResponse[] profiles;
        try {
            profiles = restClient.get()
                    .uri(uriBuilder -> uriBuilder.path("/internal/v1/news/site-profiles")
                            .queryParam("source_id", sourceId)
                            .build())
                    .retrieve()
                    .body(SiteProfileResponse[].class);
        } catch (RestClientResponseException e) {
            throw new OrchestratorException(OrchestratorErrorCode.PROFILE_CATALOG_UNAVAILABLE,
                    "crawler-service trả lỗi " + e.getStatusCode() + " khi tra site profile");
        } catch (RestClientException e) {
            throw new OrchestratorException(OrchestratorErrorCode.PROFILE_CATALOG_UNAVAILABLE,
                    "Không gọi được crawler-service để lấy site profile: " + e.getMessage());
        }

        if (profiles == null) {
            return Optional.empty();
        }
        return Arrays.stream(profiles)
                .filter(profile -> ACTIVE_STATUS.equals(profile.status()))
                .findFirst()
                .map(profile -> new ActiveSiteProfile(profile.id(), profile.version()));
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record SiteProfileResponse(UUID id, int version, String status) {
    }
}
