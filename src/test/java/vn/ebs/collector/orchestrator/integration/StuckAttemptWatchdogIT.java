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
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import vn.ebs.collector.orchestrator.application.job.JobQueryService;
import vn.ebs.collector.orchestrator.application.job.StuckAttemptProcessor;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobCommand;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobService;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.source.CreateSourceCommand;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;
import vn.ebs.collector.orchestrator.application.source.SourceRegistryService;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStats;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStatus;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionCompletedEvent;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionSummary;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;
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
 * Real Postgres + real Kafka: proves the stuck-attempt watchdog reclaims an attempt that never got
 * a completed event (crashed crawler worker, dropped message, etc.), that the reclaim never
 * persists a cursor, that the job actually gets retried, and that a LATE completed event for the
 * now-superseded execution_id is safely ignored (recorded as a rejected_event with reason
 * STALE_ATTEMPT, never applied to the job).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles({"worker", "outbox"})
@Testcontainers
class StuckAttemptWatchdogIT {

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
        // Near-zero grace so a 1-second deadline is already "stuck" almost immediately.
        registry.add("ebs.collector.watchdog-grace-seconds", () -> "1");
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

    @Autowired
    SourceRegistryService sourceRegistryService;
    @Autowired
    SourceLifecycleService sourceLifecycleService;
    @Autowired
    TriggerCrawlJobService triggerCrawlJobService;
    @Autowired
    JobQueryService jobQueryService;
    @Autowired
    StuckAttemptProcessor stuckAttemptProcessor;
    @Autowired
    MutableSiteProfileCatalog siteProfileCatalogStub;
    @Autowired
    ObjectMapper objectMapper;
    @Autowired
    JdbcClient jdbcClient;

    private Source createActiveSource(String name, String host) {
        Source created = sourceRegistryService.create(new CreateSourceCommand(
                name, SourceType.NEWS_SITE, "https://" + host, List.of(host),
                null, null, null, null, null, null));
        siteProfileCatalogStub.approvedSourceIds.add(created.id());
        return sourceLifecycleService.activate(created.id(), "tester", null);
    }

    private void publish(UUID partitionKey, String json) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>("collector.news.execution.completed", partitionKey.toString(), json))
                    .get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void aTimedOutAttemptIsReclaimedRetriedAndItsLateCompletionIsIgnored() throws Exception {
        Source source = createActiveSource("Watchdog source", "watchdog.example.com");
        UUID sourceId = source.id();

        var trigger = triggerCrawlJobService.trigger(new TriggerCrawlJobCommand(
                List.of(sourceId), CrawlJobMode.INCREMENTAL, null, null, null, null,
                /* deadlineSeconds */ 1, "watchdog-test", "corr-" + UUID.randomUUID(), "idem-" + UUID.randomUUID()));
        UUID jobId = trigger.jobs().get(0).jobId();

        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> !jobQueryService.getAttempts(jobId).isEmpty());
        JobAttempt firstAttempt = jobQueryService.getAttempts(jobId).get(0);

        // Never send a completed event for this attempt — simulates a crashed/unresponsive crawler.
        // Drive the watchdog directly (deterministic) instead of waiting on its real @Scheduled tick;
        // it naturally waits out the deadline+grace window since processOne() returns false until then.
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> stuckAttemptProcessor.processOne());

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JobAttempt reloaded = jobQueryService.getAttempts(jobId).stream()
                    .filter(a -> a.executionId().equals(firstAttempt.executionId())).findFirst().orElseThrow();
            assertThat(reloaded.status()).isEqualTo(AttemptStatus.TIMED_OUT);
            assertThat(reloaded.nextCursor()).isNull();
        });

        // The timed-out attempt is retryable (ATTEMPT_TIMED_OUT is always ALWAYS_RETRY) — a second
        // attempt must eventually get dispatched.
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> jobQueryService.getAttempts(jobId).size() == 2);

        // A late completed event for the now-superseded first execution_id must be ignored, not
        // applied to the job, and recorded as evidence (rejected_event, reason STALE_ATTEMPT).
        NewsExecutionSummary lateSummary = new NewsExecutionSummary(firstAttempt.executionId(), jobId, sourceId,
                "corr-late-" + UUID.randomUUID(), ExecutionStatus.SUCCEEDED, UUID.randomUUID(), 1,
                new ExecutionStats(5, 5, 5, 0, 0, 100L), "cursor-late", List.of(), null,
                Instant.now(), "crawler-service/test");
        NewsExecutionCompletedEvent lateEvent = new NewsExecutionCompletedEvent(UUID.randomUUID(),
                NewsExecutionCompletedEvent.EVENT_TYPE, "1.0", Instant.now(), "crawler-service",
                lateSummary.correlationId(), lateSummary);
        publish(sourceId, objectMapper.writeValueAsString(lateEvent));

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Integer count = jdbcClient.sql("SELECT count(*) FROM collector.rejected_event WHERE reason_code = 'STALE_ATTEMPT'")
                    .query(Integer.class).single();
            assertThat(count).isGreaterThanOrEqualTo(1);
        });
        // The late event must not have resurrected the job as COMPLETED via the superseded attempt.
        assertThat(jobQueryService.getJob(jobId).status()).isNotEqualTo(vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus.COMPLETED);
    }
}
