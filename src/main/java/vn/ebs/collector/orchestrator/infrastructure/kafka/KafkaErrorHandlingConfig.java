package vn.ebs.collector.orchestrator.infrastructure.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import vn.ebs.collector.orchestrator.application.port.out.RejectedEventRepository;
import vn.ebs.collector.orchestrator.domain.job.RejectedEvent;
import vn.ebs.collector.orchestrator.domain.job.RejectedEventReason;

/**
 * Transport-level poison-message handling. {@code NewsExecutionCompletedListener}/
 * {@code NewsExecutionDlqListener} throw {@link IllegalStateException} from their {@code readEvent()}
 * when the raw payload fails JSON deserialization — before ever reaching business logic, so
 * {@code JobFailureHandler}/rejected-event writes inside the application layer never see it. Without
 * this handler, Spring Kafka's default record recovery just logs and skips the record after
 * exhausting retries, and the poison message disappears with no evidence. This {@link CommonErrorHandler}
 * bean is picked up automatically by Spring Boot's autoconfigured
 * {@code ConcurrentKafkaListenerContainerFactoryConfigurer} (there is no custom
 * {@code kafkaListenerContainerFactory} bean in this module to override it) — see
 * {@code ConcurrentKafkaListenerContainerFactoryConfigurer#configure}, which calls
 * {@code setCommonErrorHandler} whenever exactly one {@link CommonErrorHandler} bean is present.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    @Bean
    public CommonErrorHandler kafkaErrorHandler(RejectedEventRepository rejectedEventRepository,
                                                 PlatformTransactionManager txManager) {
        TransactionTemplate transactionTemplate = new TransactionTemplate(txManager);
        ConsumerRecordRecoverer recoverer = (record, exception) ->
                recover(record, exception, rejectedEventRepository, transactionTemplate);
        return new DefaultErrorHandler(recoverer);
    }

    private void recover(ConsumerRecord<?, ?> record, Exception exception,
                          RejectedEventRepository rejectedEventRepository,
                          TransactionTemplate transactionTemplate) {
        String payload = record.value() != null ? record.value().toString() : null;
        log.error("Bỏ qua message độc trên topic {} (partition={}, offset={}) sau khi hết số lần thử lại: {}",
                record.topic(), record.partition(), record.offset(), exception.getMessage());
        // Runs outside the listener's own @Transactional scope (invoked by the error-handling
        // infrastructure after the listener method itself has given up) — needs its own transaction.
        transactionTemplate.executeWithoutResult(status -> rejectedEventRepository.insert(new RejectedEvent(
                null, record.topic(), null, null, RejectedEventReason.UNPARSEABLE_PAYLOAD,
                null, exception.getMessage(), payload, null)));
    }
}
