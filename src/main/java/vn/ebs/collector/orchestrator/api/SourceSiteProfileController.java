package vn.ebs.collector.orchestrator.api;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpHeaders;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;
import vn.ebs.collector.orchestrator.application.source.SourceRegistryService;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Public orchestration facade for crawler-owned site profiles. The portal never
 * needs to know the crawler-service internal address and profile generation is
 * always built from the canonical source snapshot owned by this service.
 */
@RestController
@RequestMapping("/api/v1/collector/sources/{sourceId}/site-profile")
@Profile("api")
public class SourceSiteProfileController {
    private final SourceRegistryService sources;
    private final RestClient crawler;

    public SourceSiteProfileController(SourceRegistryService sources, RestClient crawlerRestClient) {
        this.sources = sources;
        this.crawler = crawlerRestClient;
    }

    @GetMapping
    public JsonNode current(@PathVariable UUID sourceId) {
        requireNewsSource(sourceId);
        JsonNode profiles = crawler.get().uri(builder -> builder
                .path("/internal/v1/news/site-profiles")
                .queryParam("source_id", sourceId).build()).retrieve().body(JsonNode.class);
        if (profiles == null || !profiles.isArray() || profiles.isEmpty()) {
            return com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.nullNode();
        }
        for (JsonNode profile : profiles) {
            if ("ACTIVE".equals(profile.path("status").asText())) return profile;
        }
        return profiles.get(0);
    }

    @PostMapping("/generate")
    public JsonNode generate(@PathVariable UUID sourceId,
                             @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
                             @RequestHeader(value = "X-Correlation-ID", required = false) String correlationId) {
        Source source = requireNewsSource(sourceId);
        Map<String, Object> snapshot = new LinkedHashMap<>();
        snapshot.put("source_id", source.id());
        snapshot.put("base_url", source.baseUrl());
        snapshot.put("allowed_domains", source.allowedDomains());
        snapshot.put("respect_robots_txt", source.respectRobotsTxt());
        snapshot.put("allow_heuristic_fallback", source.allowHeuristicFallback());
        Map<String, Object> body = Map.of("source", snapshot, "start_url", source.baseUrl());
        return crawler.post().uri("/internal/v1/news/site-profile-generations")
                .header("Idempotency-Key", valueOrUuid(idempotencyKey))
                .header("X-Correlation-ID", valueOrUuid(correlationId))
                .body(body).retrieve().body(JsonNode.class);
    }

    @GetMapping("/operations/{operationId}")
    public JsonNode operation(@PathVariable UUID sourceId, @PathVariable UUID operationId) {
        requireNewsSource(sourceId);
        return crawler.get().uri("/internal/v1/news/site-profile-generations/{id}", operationId)
                .retrieve().body(JsonNode.class);
    }

    @PostMapping("/{profileId}/test")
    public JsonNode test(@PathVariable UUID sourceId, @PathVariable UUID profileId,
                         @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
                         @RequestHeader(value = "X-Correlation-ID", required = false) String correlationId) {
        requireNewsSource(sourceId);
        return crawler.post().uri("/internal/v1/news/site-profiles/{id}/tests", profileId)
                .header("Idempotency-Key", valueOrUuid(idempotencyKey))
                .header("X-Correlation-ID", valueOrUuid(correlationId))
                .retrieve().body(JsonNode.class);
    }

    @PostMapping("/{profileId}/activate")
    public JsonNode activate(@PathVariable UUID sourceId, @PathVariable UUID profileId) {
        requireNewsSource(sourceId);
        return crawler.post().uri("/internal/v1/news/site-profiles/{id}/activate", profileId)
                .retrieve().body(JsonNode.class);
    }

    private Source requireNewsSource(UUID sourceId) {
        Source source = sources.get(sourceId);
        if (source.sourceType() != SourceType.NEWSPAPER && source.sourceType() != SourceType.NEWS_SITE) {
            throw new IllegalArgumentException("Site profile chỉ áp dụng cho nguồn báo hoặc trang tin");
        }
        return source;
    }

    private static String valueOrUuid(String value) {
        return value == null || value.isBlank() ? UUID.randomUUID().toString() : value;
    }
}
