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
import vn.ebs.collector.orchestrator.application.job.DeadLetterService;
import vn.ebs.collector.orchestrator.application.job.JobQueryService;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobCommand;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobService;
import vn.ebs.collector.orchestrator.application.port.out.JobDeadLetterRepository;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.source.SourceCursorService;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.application.source.SourceRegistryService;
import vn.ebs.collector.orchestrator.domain.contract.news.CrawlerErrorCode;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionError;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStats;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStatus;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionCompletedEvent;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionSummary;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;
import vn.ebs.collector.orchestrator.application.source.CreateSourceCommand;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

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
 * Real Postgres + real Kafka: proves job-level retry actually round-trips through a real dispatch
 * cycle (not just the domain-level RetryPolicy unit tests), that a FAILED attempt's next_cursor is
 * never persisted (finding #1 in the phase-03 design doc), that a pending retry never bumps the
 * source's failure streak, that a non-retryable error dead-letters on the very first attempt, and
 * that redrive mints a brand-new job while preserving the original correlation_id.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles({"worker", "outbox"})
@Testcontainers
class JobRetryIT {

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
        // Keep retry backoff short so a retried job comes back around within the test's Awaitility window.
        registry.add("ebs.collector.retry-backoff-base-seconds", () -> "1");
        registry.add("ebs.collector.retry-backoff-max-seconds", () -> "2");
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
    SourceCursorService sourceCursorService;
    @Autowired
    JobDeadLetterRepository jobDeadLetterRepository;
    @Autowired
    DeadLetterService deadLetterService;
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

    private Attempt triggerAndAwaitAttempt(UUID sourceId, String label) {
        var trigger = triggerCrawlJobService.trigger(new TriggerCrawlJobCommand(
                List.of(sourceId), CrawlJobMode.INCREMENTAL, null, null, null, null, null,
                "job-retry-test", "corr-" + label + "-" + UUID.randomUUID(), "idem-" + UUID.randomUUID()));
        UUID jobId = trigger.jobs().get(0).jobId();
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> !jobQueryService.getAttempts(jobId).isEmpty());
        UUID executionId = jobQueryService.getAttempts(jobId).get(0).executionId();
        return new Attempt(jobId, executionId);
    }

    private void publishCompleted(UUID executionId, UUID jobId, UUID sourceId, ExecutionStatus status,
                                   int published, ExecutionError error, String nextCursor) throws Exception {
        NewsExecutionSummary summary = new NewsExecutionSummary(executionId, jobId, sourceId,
                "corr-completed-" + UUID.randomUUID(), status, UUID.randomUUID(), 1,
                new ExecutionStats(published + 1, published + 1, published, 0, error != null ? 1 : 0, 100L),
                nextCursor, List.of(), error, Instant.now(), "crawler-service/test");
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
    void retryableFailureWithCursorEventuallySucceedsWithoutLeakingTheFailedCursor() throws Exception {
        Source source = createActiveSource("Retry success source", "retry-success.example.com");
        UUID sourceId = source.id();

        Attempt first = triggerAndAwaitAttempt(sourceId, "retry-ok");
        publishCompleted(first.executionId(), first.jobId(), sourceId, ExecutionStatus.FAILED, 0,
                new ExecutionError(CrawlerErrorCode.NAVIGATION_TIMEOUT, "timeout thoáng qua", true, null),
                "cursor-from-failed-attempt");

        // Job must cycle back to QUEUED and get dispatched a second time — the retry must actually happen.
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .until(() -> jobQueryService.getAttempts(first.jobId()).size() == 2);

        // The cursor from the FAILED attempt must never have been persisted (finding #1).
        assertThat(sourceCursorService.get(sourceId)).isEmpty();
        // A pending retry must never have bumped the source's failure streak.
        assertThat(sourceRegistryService.get(sourceId).consecutiveJobFailures()).isEqualTo(0);

        UUID secondExecutionId = jobQueryService.getAttempts(first.jobId()).get(1).executionId();
        publishCompleted(secondExecutionId, first.jobId(), sourceId, ExecutionStatus.SUCCEEDED, 7,
                null, "cursor-real");

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            CrawlJob job = jobQueryService.getJob(first.jobId());
            assertThat(job.status()).isEqualTo(CrawlJobStatus.COMPLETED);
            assertThat(job.itemsPublished()).isEqualTo(7);
        });
        assertThat(sourceCursorService.get(sourceId)).isPresent();
        assertThat(sourceCursorService.get(sourceId).get().cursorValue()).isEqualTo("cursor-real");
        assertThat(sourceRegistryService.get(sourceId).consecutiveJobFailures()).isEqualTo(0);
    }

    @Test
    void nonRetryableFailureDeadLettersOnFirstAttemptWithoutConsumingASecondOne() throws Exception {
        Source source = createActiveSource("Non retryable source", "non-retryable.example.com");
        UUID sourceId = source.id();

        Attempt attempt = triggerAndAwaitAttempt(sourceId, "dlq");
        publishCompleted(attempt.executionId(), attempt.jobId(), sourceId, ExecutionStatus.FAILED, 0,
                new ExecutionError(CrawlerErrorCode.STRUCTURE_DRIFT, "site profile lỗi thời", false, null),
                null);

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(jobQueryService.getJob(attempt.jobId()).status()).isEqualTo(CrawlJobStatus.DEAD_LETTERED));

        // Never a second attempt for a non-retryable code.
        assertThat(jobQueryService.getAttempts(attempt.jobId())).hasSize(1);
        assertThat(sourceRegistryService.get(sourceId).consecutiveJobFailures()).isEqualTo(1);

        List<JobDeadLetter> open = jobDeadLetterRepository.list(DeadLetterStatus.OPEN, 50, 0).stream()
                .filter(e -> e.jobId().equals(attempt.jobId())).toList();
        assertThat(open).hasSize(1);
        assertThat(open.get(0).reasonCode()).isEqualTo(GiveUpReason.NON_RETRYABLE_ERROR);
    }

    @Test
    void redrivingADeadLetterMintsABrandNewJobAndPreservesCorrelationId() throws Exception {
        Source source = createActiveSource("Redrive source", "redrive.example.com");
        UUID sourceId = source.id();

        Attempt attempt = triggerAndAwaitAttempt(sourceId, "redrive");
        CrawlJob originalJob = jobQueryService.getJob(attempt.jobId());
        publishCompleted(attempt.executionId(), attempt.jobId(), sourceId, ExecutionStatus.FAILED, 0,
                new ExecutionError(CrawlerErrorCode.STRUCTURE_DRIFT, "site profile lỗi thời", false, null),
                null);
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(jobQueryService.getJob(attempt.jobId()).status()).isEqualTo(CrawlJobStatus.DEAD_LETTERED));

        JobDeadLetter entry = jobDeadLetterRepository.list(DeadLetterStatus.OPEN, 50, 0).stream()
                .filter(e -> e.jobId().equals(attempt.jobId())).findFirst().orElseThrow();

        CrawlJob redriven = deadLetterService.redrive(entry.id(), null, null, null, false, "operator", "thử lại thủ công");

        assertThat(redriven.jobId()).isNotEqualTo(attempt.jobId());
        assertThat(redriven.status()).isEqualTo(CrawlJobStatus.QUEUED);
        assertThat(redriven.correlationId()).isEqualTo(originalJob.correlationId());
        assertThat(jobDeadLetterRepository.findById(entry.id()).orElseThrow().status()).isEqualTo(DeadLetterStatus.REDRIVEN);
        assertThat(jobDeadLetterRepository.findById(entry.id()).orElseThrow().redrivenJobId()).isEqualTo(redriven.jobId());
    }
}
