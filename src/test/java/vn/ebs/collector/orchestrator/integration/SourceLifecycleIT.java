package vn.ebs.collector.orchestrator.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;

import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Full source-registry lifecycle against real Postgres (no Kafka needed — profile "api" only,
 * so the dispatcher/outbox/listeners never start). Proves the state machine, escalation gate,
 * PATCH merge-validation, and the SOURCE_HAS_HISTORY / SOURCE_NOT_DISPATCHABLE guards end to end.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@AutoConfigureMockMvc
@ActiveProfiles("api")
@Testcontainers
class SourceLifecycleIT {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:18-alpine")
            .withDatabaseName("ebs").withUsername("ebs").withPassword("ebs-local");

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @TestConfiguration
    static class StubSiteProfileConfig {
        @Bean
        @Primary
        MutableSiteProfileCatalog stubSiteProfileCatalog() {
            return new MutableSiteProfileCatalog();
        }
    }

    static class MutableSiteProfileCatalog implements SiteProfileCatalog {
        final Set<UUID> approvedSourceIds = ConcurrentHashMap.newKeySet();

        @Override
        public Optional<ActiveSiteProfile> findActiveProfile(UUID sourceId) {
            return approvedSourceIds.contains(sourceId)
                    ? Optional.of(new ActiveSiteProfile(UUID.randomUUID(), 1))
                    : Optional.empty();
        }
    }

    @Autowired
    MockMvc mockMvc;
    @Autowired
    ObjectMapper objectMapper;
    @Autowired
    MutableSiteProfileCatalog siteProfileCatalogStub;

    @Test
    void fullSourceLifecycleWalkthrough() throws Exception {
        MvcResult createResult = mockMvc.perform(post("/api/v1/collector/sources")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"Test source","source_type":"NEWS_SITE",
                                 "base_url":"https://example.com","allowed_domains":["example.com"]}
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("DRAFT"))
                .andExpect(jsonPath("$.consecutive_job_failures").value(0))
                .andExpect(jsonPath("$.failure_threshold").value(5))
                .andReturn();
        JsonNode created = objectMapper.readTree(createResult.getResponse().getContentAsString());
        UUID id = UUID.fromString(created.get("id").asText());

        mockMvc.perform(post("/api/v1/collector/sources/{id}/activate", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("NO_ACTIVE_SITE_PROFILE"));

        siteProfileCatalogStub.approvedSourceIds.add(id);
        mockMvc.perform(post("/api/v1/collector/sources/{id}/activate", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));
        mockMvc.perform(get("/api/v1/collector/sources/{id}/status-history", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(2)));

        mockMvc.perform(post("/api/v1/collector/sources/{id}/activate", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("INVALID_STATE_TRANSITION"));
        mockMvc.perform(post("/api/v1/collector/sources/{id}/reset", id))
                .andExpect(status().isConflict());

        mockMvc.perform(post("/api/v1/collector/sources/{id}/pause", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"));
        mockMvc.perform(post("/api/v1/collector/sources/{id}/disable", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DISABLED"));
        mockMvc.perform(post("/api/v1/collector/sources/{id}/activate", id))
                .andExpect(status().isConflict());
        mockMvc.perform(post("/api/v1/collector/sources/{id}/reset", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DRAFT"));

        mockMvc.perform(patch("/api/v1/collector/sources/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"objective\":\"tin tuc\",\"failure_threshold\":3}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.failure_threshold").value(3));
        mockMvc.perform(patch("/api/v1/collector/sources/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"source_type\":\"NEWS_SITE\",\"base_url\":\"https://www.facebook.com/x\"}"))
                .andExpect(status().isUnprocessableEntity());
        mockMvc.perform(patch("/api/v1/collector/sources/{id}", id)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"unknown_field\":1}"))
                .andExpect(status().isBadRequest());

        mockMvc.perform(get("/api/v1/collector/sources/{id}/cursor", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.cursor_value").doesNotExist());
        mockMvc.perform(delete("/api/v1/collector/sources/{id}/cursor", id))
                .andExpect(status().isNoContent());

        mockMvc.perform(delete("/api/v1/collector/sources/{id}", id))
                .andExpect(status().isNoContent());
        mockMvc.perform(delete("/api/v1/collector/sources/{id}", id))
                .andExpect(status().isNotFound());
    }

    @Test
    void deleteIsBlockedByCrawlHistoryAndTriggerRejectsNonActiveSource() throws Exception {
        MvcResult createResult = mockMvc.perform(post("/api/v1/collector/sources")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"name":"With history","source_type":"NEWS_SITE",
                                 "base_url":"https://history.example.com","allowed_domains":["history.example.com"]}
                                """))
                .andExpect(status().isCreated())
                .andReturn();
        JsonNode created = objectMapper.readTree(createResult.getResponse().getContentAsString());
        UUID id = UUID.fromString(created.get("id").asText());
        siteProfileCatalogStub.approvedSourceIds.add(id);
        mockMvc.perform(post("/api/v1/collector/sources/{id}/activate", id)).andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/collector/crawl-jobs")
                        .header("Idempotency-Key", "idem-" + UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"source_ids\":[\"" + id + "\"]}"))
                .andExpect(status().isAccepted());

        mockMvc.perform(delete("/api/v1/collector/sources/{id}", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("SOURCE_HAS_HISTORY"));
        mockMvc.perform(get("/api/v1/collector/sources/{id}", id)).andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/collector/sources/{id}/pause", id)).andExpect(status().isOk());
        mockMvc.perform(post("/api/v1/collector/crawl-jobs")
                        .header("Idempotency-Key", "idem-" + UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"source_ids\":[\"" + id + "\"]}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("SOURCE_NOT_DISPATCHABLE"));
    }
}
