package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.RejectedEventRepository;
import vn.ebs.collector.orchestrator.domain.job.RejectedEvent;

@Repository
public class JdbcRejectedEventRepository implements RejectedEventRepository {

    private final JdbcClient jdbcClient;

    public JdbcRejectedEventRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public void insert(RejectedEvent event) {
        jdbcClient.sql("""
                        INSERT INTO collector.rejected_event
                            (topic, event_type, event_id, reason_code, correlation_id, error_message, payload)
                        VALUES
                            (:topic, :eventType, :eventId, :reasonCode, :correlationId, :errorMessage, :payload)
                        """)
                .param("topic", event.topic())
                .param("eventType", event.eventType())
                .param("eventId", event.eventId())
                .param("reasonCode", event.reasonCode().name())
                .param("correlationId", event.correlationId())
                .param("errorMessage", event.errorMessage())
                .param("payload", event.payload())
                .update();
    }
}
