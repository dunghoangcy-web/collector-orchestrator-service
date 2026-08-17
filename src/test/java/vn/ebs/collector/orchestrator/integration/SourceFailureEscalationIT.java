package vn.ebs.collector.orchestrator.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import vn.ebs.collector.orchestrator.application.job.JobQueryService;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobCommand;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobService;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.source.CreateSourceCommand;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.application.source.SourceRegistryService;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStats;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStatus;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionCompletedEvent;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionSummary;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceStatusHistory;
import vn.ebs.collector.orchestrator.domain.source.SourceType;
import vn.ebs.collector.orchestrator.domain.source.StatusChangeReason;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real Postgres + real Kafka: proves job-level failures dispatched through the real
 * scheduler/outbox flow actually escalate the source to ERROR (and that recovery resets the
 * streak), and that the claimForDispatch SQL gate really hides jobs of a non-ACTIVE source.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles({"worker", "outbox"})
@Testcontainers
class SourceFailureEscalationIT {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:18-alpine")
            .withDatabaseName("ebs").withUsername("ebs").withPassword("ebs-local");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.1"));

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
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

    private record Attempt(UUID jobId, UUID executionId) {
    }

    @Autowired
    SourceRegistryService sourceRegistryService;
    @Autowired
    SourceLifecycleService sourceLifecycleService;
    @Autowired
    TriggerCrawlJobService triggerCrawlJobService;
    @Autowired
    JobQueryService jobQueryService;
    @Autowired
    CrawlJobRepository crawlJobRepository;
    @Autowired
    MutableSiteProfileCatalog siteProfileCatalogStub;
    @Autowired
    ObjectMapper objectMapper;

    private Source createActiveSource(String name, String host) {
        Source created = sourceRegistryService.create(new CreateSourceCommand(
                name, SourceType.NEWS_SITE, "https://" + host, List.of(host),
                null, null, null, null, null, null));
        siteProfileCatalogStub.approvedSourceIds.add(created.id());
        return sourceLifecycleService.activate(created.id(), "tester", null);
    }

    private Attempt triggerAndAwaitAttempt(UUID sourceId) {
        var trigger = triggerCrawlJobService.trigger(new TriggerCrawlJobCommand(
                List.of(sourceId), CrawlJobMode.INCREMENTAL, null, null, null, null, null,
                "escalation-test", "corr-" + UUID.randomUUID(), "idem-" + UUID.randomUUID()));
        UUID jobId = trigger.jobs().get(0).jobId();
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> !jobQueryService.getAttempts(jobId).isEmpty());
        UUID executionId = jobQueryService.getAttempts(jobId).get(0).executionId();
        return new Attempt(jobId, executionId);
    }

    private void publishCompleted(Attempt attempt, UUID sourceId, ExecutionStatus status, int published)
            throws Exception {
        NewsExecutionSummary summary = new NewsExecutionSummary(attempt.executionId(), attempt.jobId(), sourceId,
                "corr-completed-" + UUID.randomUUID(), status, UUID.randomUUID(), 1,
                new ExecutionStats(published + 1, published + 1, published, 0, 0, 100L),
                null, List.of(), null, Instant.now(), "crawler-service/test");
        NewsExecutionCompletedEvent event = new NewsExecutionCompletedEvent(UUID.randomUUID(),
                NewsExecutionCompletedEvent.EVENT_TYPE, "1.0", Instant.now(), "crawler-service",
                summary.correlationId(), summary);
        String json = objectMapper.writeValueAsString(event);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>("collector.news.execution.completed", sourceId.toString(), json))
                    .get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void fiveConsecutiveFailuresEscalateSourceToError() throws Exception {
        Source source = createActiveSource("Escalation source", "escalation.example.com");

        for (int i = 0; i < 5; i++) {
            Attempt attempt = triggerAndAwaitAttempt(source.id());
            publishCompleted(attempt, source.id(), ExecutionStatus.FAILED, 0);
        }

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Source current = sourceRegistryService.get(source.id());
            assertThat(current.status()).isEqualTo(SourceStatus.ERROR);
            assertThat(current.consecutiveJobFailures()).isEqualTo(5);
        });

        List<SourceStatusHistory> history = sourceLifecycleService.history(source.id(), 50, 0);
        long escalations = history.stream().filter(h -> h.reason() == StatusChangeReason.FAILURE_THRESHOLD).count();
        assertThat(escalations).isEqualTo(1);
    }

    @Test
    void recoveryResetsTheFailureStreak() throws Exception {
        Source source = createActiveSource("Recovery source", "recovery.example.com");

        publishCompleted(triggerAndAwaitAttempt(source.id()), source.id(), ExecutionStatus.FAILED, 0);
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .until(() -> sourceRegistryService.get(source.id()).consecutiveJobFailures() == 1);

        publishCompleted(triggerAndAwaitAttempt(source.id()), source.id(), ExecutionStatus.SUCCEEDED, 7);

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Source current = sourceRegistryService.get(source.id());
            assertThat(current.consecutiveJobFailures()).isEqualTo(0);
            assertThat(current.status()).isEqualTo(SourceStatus.ACTIVE);
        });
    }

    @Test
    void dispatcherNeverClaimsAJobWhoseSourceIsNotActive() {
        Source source = createActiveSource("Gated source", "gated.example.com");
        sourceLifecycleService.disable(source.id(), "tester", null);

        CrawlJob directlyQueuedJob = new CrawlJob(null, source.id(), CrawlJobType.MANUAL,
                CollectorRoute.CRAWLER_NEWS, CrawlJobMode.INCREMENTAL, CrawlJobStatus.QUEUED, 5, null, null, null,
                900, "corr-gate-test", "tester", 0, 1, 0, Instant.now(), 0, 0, 0, 0, 0, null, null,
                Instant.now(), null, null, null, null);
        CrawlJob inserted = crawlJobRepository.insert(directlyQueuedJob);

        Awaitility.await().pollDelay(Duration.ofSeconds(6)).atMost(Duration.ofSeconds(8))
                .untilAsserted(() -> assertThat(jobQueryService.getJob(inserted.jobId()).status())
                        .isEqualTo(CrawlJobStatus.QUEUED));
    }
}
