package vn.ebs.collector.orchestrator.infrastructure.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.application.job.ExecutionCompletionService;
import vn.ebs.collector.orchestrator.domain.contract.news.NewsExecutionCompletedEvent;

@Component
@Profile("worker")
public class NewsExecutionCompletedListener {

    private final ExecutionCompletionService completionService;
    private final ObjectMapper objectMapper;

    public NewsExecutionCompletedListener(ExecutionCompletionService completionService, ObjectMapper objectMapper) {
        this.completionService = completionService;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "${ebs.collector.news-completed-topic}")
    public void onMessage(String payload, Acknowledgment acknowledgment) {
        NewsExecutionCompletedEvent event = readEvent(payload);
        completionService.apply(event);
        acknowledgment.acknowledge();
    }

    private NewsExecutionCompletedEvent readEvent(String payload) {
        try {
            return objectMapper.readValue(payload, NewsExecutionCompletedEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Payload completed event không hợp lệ", e);
        }
    }
}
