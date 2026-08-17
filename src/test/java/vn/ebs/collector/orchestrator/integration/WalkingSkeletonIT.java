package vn.ebs.collector.orchestrator.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import vn.ebs.collector.orchestrator.application.job.TriggerResult;
import vn.ebs.collector.orchestrator.application.port.out.SiteProfileCatalog;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStats;
import vn.ebs.collector.orchestrator.domain.contract.news.ExecutionStatus;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionCompletedEvent;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionSummary;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Proves the whole Phase 1 control-plane loop against REAL Postgres + REAL Kafka (no mocks):
 * trigger job -> real dispatcher -> real outbox -> real Kafka publish (producer leg), then a
 * hand-crafted completed event through real Kafka -> real @KafkaListener -> job COMPLETED
 * (consumer leg). The only stub is the crawler-service site-profile HTTP lookup (Phase 1
 * scope does not stand up a real crawler-service container).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles({"worker", "outbox"})
@Testcontainers
class WalkingSkeletonIT {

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
        SiteProfileCatalog stubSiteProfileCatalog() {
            return sourceId -> Optional.of(new SiteProfileCatalog.ActiveSiteProfile(UUID.randomUUID(), 1));
        }
    }

    @Autowired
    SourceRepository sourceRepository;
    @Autowired
    TriggerCrawlJobService triggerCrawlJobService;
    @Autowired
    JobQueryService jobQueryService;
    @Autowired
    ObjectMapper objectMapper;

    @Test
    void newsExecutionRoundTripsThroughRealKafka() throws Exception {
        Source draft = new Source(null, "Walking skeleton source", SourceType.NEWS_SITE,
                "https://example.com", List.of("example.com"), SourceStatus.ACTIVE,
                CrawlMethod.SITE_PROFILE_RULE, true, false, null, 5, 20, 0, 5, null, null);
        Source source = sourceRepository.insert(draft);

        TriggerResult trigger = triggerCrawlJobService.trigger(new TriggerCrawlJobCommand(
                List.of(source.id()), CrawlJobMode.INCREMENTAL, null, null, null, null, null,
                "walking-skeleton-test", "corr-" + UUID.randomUUID(), "idem-" + UUID.randomUUID()));
        UUID jobId = trigger.jobs().get(0).jobId();

        // Producer leg: the real dispatcher + real outbox relay must publish to real Kafka.
        ConsumerRecord<String, String> published = consumeOneRecord("collector.news.execution.requested");
        assertThat(published.key()).isEqualTo(source.id().toString());
        JsonNode requestPayload = objectMapper.readTree(published.value()).get("payload");
        UUID executionId = UUID.fromString(requestPayload.get("execution_id").asText());

        // Consumer leg: a hand-crafted completed event through real Kafka must reach the real listener.
        String completedJson = buildCompletedEventJson(executionId, jobId, source.id());
        publish("collector.news.execution.completed", source.id().toString(), completedJson);

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            CrawlJob job = jobQueryService.getJob(jobId);
            assertThat(job.status()).isEqualTo(CrawlJobStatus.COMPLETED);
            assertThat(job.itemsPublished()).isEqualTo(7);
        });
    }

    private String buildCompletedEventJson(UUID executionId, UUID jobId, UUID sourceId) throws Exception {
        NewsExecutionSummary summary = new NewsExecutionSummary(
                executionId, jobId, sourceId, "corr-completed-" + UUID.randomUUID(),
                ExecutionStatus.SUCCEEDED, UUID.randomUUID(), 1,
                new ExecutionStats(10, 10, 7, 3, 0, 1500L),
                "cursor-1", List.of(), null, Instant.now(), "crawler-service/test");
        NewsExecutionCompletedEvent event = new NewsExecutionCompletedEvent(
                UUID.randomUUID(), NewsExecutionCompletedEvent.EVENT_TYPE, "1.0", Instant.now(),
                "crawler-service", summary.correlationId(), summary);
        return objectMapper.writeValueAsString(event);
    }

    private ConsumerRecord<String, String> consumeOneRecord(String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 30_000;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                for (ConsumerRecord<String, String> record : records) {
                    return record;
                }
            }
            throw new AssertionError("Không nhận được message nào trên topic " + topic + " trong 30s");
        }
    }

    private void publish(String topic, String key, String value) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>(topic, key, value)).get(10, TimeUnit.SECONDS);
        }
    }
}
