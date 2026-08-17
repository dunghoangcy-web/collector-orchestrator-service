package vn.ebs.collector.orchestrator.infrastructure.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.application.port.out.OutboxRepository;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;
import vn.ebs.collector.orchestrator.domain.outbox.OutboxEvent;

import java.util.List;

/** Relays collector.outbox_event rows to Kafka at-least-once, mirroring crawler-outbox's loop. */
@Component
@Profile("outbox")
public class OutboxRelayRunner {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayRunner.class);

    private final OutboxRepository outboxRepository;
    private final KafkaOutboxPublisher publisher;
    private final OrchestratorProperties properties;

    public OutboxRelayRunner(OutboxRepository outboxRepository, KafkaOutboxPublisher publisher,
                             OrchestratorProperties properties) {
        this.outboxRepository = outboxRepository;
        this.publisher = publisher;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${ebs.collector.outbox-idle-poll-delay-ms}")
    public void publishBatch() {
        List<OutboxEvent> claimed = outboxRepository.claimBatch(properties.outboxBatchSize());
        for (OutboxEvent event : claimed) {
            try {
                publisher.publish(event.topic(), event.partitionKey(), event.payloadJson());
                outboxRepository.markPublished(event.id());
            } catch (Exception e) {
                log.warn("Publish outbox event {} thất bại, sẽ retry theo backoff: {}", event.id(), e.toString());
                outboxRepository.markFailed(event.id(), e.getClass().getSimpleName());
            }
        }
    }
}
