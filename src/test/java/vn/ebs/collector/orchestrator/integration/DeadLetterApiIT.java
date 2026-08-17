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
import vn.ebs.collector.orchestrator.application.job.DeadLetterService;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobCommand;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobService;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.source.CreateSourceCommand;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.application.source.SourceRegistryService;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Real Postgres (no Kafka needed — profile "api" only, so the dispatcher/listeners never start).
 * Puts a job into DEAD_LETTERED directly (the retry/give-up decision path itself is already proven
 * end to end by JobRetryIT); this test proves the DLQ REST surface: list/get/redrive/dismiss and
 * their 404/409 guards.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.MOCK)
@AutoConfigureMockMvc
@ActiveProfiles("api")
@Testcontainers
class DeadLetterApiIT {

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
    @Autowired
    SourceRegistryService sourceRegistryService;
    @Autowired
    SourceLifecycleService sourceLifecycleService;
    @Autowired
    TriggerCrawlJobService triggerCrawlJobService;
    @Autowired
    CrawlJobRepository crawlJobRepository;
    @Autowired
    DeadLetterService deadLetterService;

    /** Triggers a real job then puts it straight into DEAD_LETTERED via the same repository call
     *  JobFailureHandler uses, bypassing dispatch/Kafka entirely — appropriate here since this test
     *  targets the REST surface, not the retry/give-up decision itself (covered by JobRetryIT). */
    private UUID createDeadLetteredJob(String host) throws Exception {
        Source created = sourceRegistryService.create(new CreateSourceCommand(
                "DLQ api source " + UUID.randomUUID(), SourceType.NEWS_SITE, "https://" + host,
                List.of(host), null, null, null, null, null, null));
        siteProfileCatalogStub.approvedSourceIds.add(created.id());
        Source source = sourceLifecycleService.activate(created.id(), "tester", null);

        var trigger = triggerCrawlJobService.trigger(new TriggerCrawlJobCommand(
                List.of(source.id()), CrawlJobMode.INCREMENTAL, null, null, null, null, null,
                "dlq-api-test", "corr-" + UUID.randomUUID(), "idem-" + UUID.randomUUID()));
        UUID jobId = trigger.jobs().get(0).jobId();

        crawlJobRepository.applyAttemptOutcome(jobId, CrawlJobStatus.DEAD_LETTERED, ExecutionOutcome.zero(),
                "STRUCTURE_DRIFT", "site profile lỗi thời", true, Instant.now());
        return jobId;
    }

    private UUID openDeadLetterEntry(UUID jobId) {
        CrawlJob job = crawlJobRepository.findById(jobId).orElseThrow();
        JobDeadLetter opened = deadLetterService.open(new JobDeadLetter(
                null, jobId, job.sourceId(), CollectorRoute.CRAWLER_NEWS, GiveUpReason.NON_RETRYABLE_ERROR,
                "STRUCTURE_DRIFT", "site profile lỗi thời", 1, null, job.correlationId(), null,
                DeadLetterStatus.OPEN, null, null, null, null, null, null));
        return opened.id();
    }

    @Test
    void listGetRedriveAndConflictOnSecondRedrive() throws Exception {
        UUID jobId = createDeadLetteredJob("dlq-api-list.example.com");
        UUID dlqId = openDeadLetterEntry(jobId);

        mockMvc.perform(get("/api/v1/collector/dead-letter-jobs").param("status", "OPEN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.job_id == '" + jobId + "')]").exists());

        mockMvc.perform(get("/api/v1/collector/dead-letter-jobs/{id}", dlqId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.job_id").value(jobId.toString()))
                .andExpect(jsonPath("$.status").value("OPEN"))
                .andExpect(jsonPath("$.reason_code").value("NON_RETRYABLE_ERROR"));

        MvcResult redriveResult = mockMvc.perform(post("/api/v1/collector/dead-letter-jobs/{id}/redrive", dlqId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"actor\":\"operator\",\"note\":\"thu lai thu cong\"}"))
                .andExpect(status().isAccepted())
                .andReturn();
        JsonNode redrivenJob = objectMapper.readTree(redriveResult.getResponse().getContentAsString());
        String redrivenJobId = redrivenJob.get("job_id").asText();
        assertThat(redrivenJobId).isNotEqualTo(jobId.toString());
        assertThat(redrivenJob.get("status").asText()).isEqualTo("QUEUED");

        mockMvc.perform(get("/api/v1/collector/dead-letter-jobs/{id}", dlqId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("REDRIVEN"))
                .andExpect(jsonPath("$.redriven_job_id").value(redrivenJobId));

        mockMvc.perform(post("/api/v1/collector/dead-letter-jobs/{id}/redrive", dlqId)
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("DEAD_LETTER_NOT_OPEN"));
    }

    @Test
    void redriveRejectsWhenSourceIsNotActive() throws Exception {
        UUID jobId = createDeadLetteredJob("dlq-api-paused.example.com");
        UUID dlqId = openDeadLetterEntry(jobId);
        UUID sourceId = crawlJobRepository.findById(jobId).orElseThrow().sourceId();

        sourceLifecycleService.pause(sourceId, "tester", null);

        mockMvc.perform(post("/api/v1/collector/dead-letter-jobs/{id}/redrive", dlqId)
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("SOURCE_NOT_DISPATCHABLE"));
    }

    @Test
    void dismissClosesAnOpenEntry() throws Exception {
        UUID jobId = createDeadLetteredJob("dlq-api-dismiss.example.com");
        UUID dlqId = openDeadLetterEntry(jobId);

        mockMvc.perform(post("/api/v1/collector/dead-letter-jobs/{id}/dismiss", dlqId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"actor\":\"operator\",\"note\":\"biet roi, bo qua\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DISMISSED"));

        mockMvc.perform(post("/api/v1/collector/dead-letter-jobs/{id}/dismiss", dlqId)
                        .contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("DEAD_LETTER_NOT_OPEN"));
    }
}
