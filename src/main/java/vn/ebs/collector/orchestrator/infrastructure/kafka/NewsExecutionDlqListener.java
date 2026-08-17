package vn.ebs.collector.orchestrator.infrastructure.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.application.job.NewsDlqHandlingService;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionDlqEvent;

/**
 * Consumes the transport-level DLQ crawler-service produces when a request WE published was
 * malformed (finding #14) — self-diagnosis only, never our own job-level DLQ.
 */
@Component
@Profile("worker")
public class NewsExecutionDlqListener {

    private final NewsDlqHandlingService dlqHandlingService;
    private final ObjectMapper objectMapper;

    public NewsExecutionDlqListener(NewsDlqHandlingService dlqHandlingService, ObjectMapper objectMapper) {
        this.dlqHandlingService = dlqHandlingService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "${ebs.collector.news-dlq-topic}", groupId = "collector-orchestrator-news-dlq")
    public void onMessage(String payload, Acknowledgment acknowledgment) {
        NewsExecutionDlqEvent event = readEvent(payload);
        dlqHandlingService.handle(event);
        acknowledgment.acknowledge();
    }

    private NewsExecutionDlqEvent readEvent(String payload) {
        try {
            return objectMapper.readValue(payload, NewsExecutionDlqEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Payload DLQ event không hợp lệ", e);
        }
    }
}
