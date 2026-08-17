package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.ConsumedEventRepository;

import java.util.UUID;

@Repository
public class JdbcConsumedEventRepository implements ConsumedEventRepository {

    private final JdbcClient jdbcClient;

    public JdbcConsumedEventRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public boolean recordIfNew(UUID eventId, String topic) {
        try {
            jdbcClient.sql("INSERT INTO collector.consumed_event (event_id, topic) VALUES (:eventId, :topic)")
                    .param("eventId", eventId)
                    .param("topic", topic)
                    .update();
            return true;
        } catch (DuplicateKeyException e) {
            return false;
        }
    }
}
