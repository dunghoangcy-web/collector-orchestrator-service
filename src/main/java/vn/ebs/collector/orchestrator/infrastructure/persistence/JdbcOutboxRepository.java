package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.OutboxRepository;
import vn.ebs.collector.orchestrator.domain.outbox.OutboxEvent;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

/** Byte-for-byte mirror of crawler-service's outbox claim/publish/backoff SQL (repository.py:445-481). */
@Repository
public class JdbcOutboxRepository implements OutboxRepository {

    private final JdbcClient jdbcClient;

    public JdbcOutboxRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public void insert(OutboxEvent event) {
        jdbcClient.sql("""
                        INSERT INTO collector.outbox_event
                            (aggregate_type, aggregate_id, topic, partition_key, event_type, payload_json,
                             status, attempts, available_at)
                        VALUES
                            (:aggregateType, :aggregateId, :topic, :partitionKey, :eventType, :payloadJson,
                             :status, :attempts, :availableAt)
                        ON CONFLICT (topic, event_type, aggregate_id) DO NOTHING
                        """)
                .param("aggregateType", event.aggregateType())
                .param("aggregateId", event.aggregateId())
                .param("topic", event.topic())
                .param("partitionKey", event.partitionKey())
                .param("eventType", event.eventType())
                .param("payloadJson", PgJsonb.of(event.payloadJson()))
                .param("status", event.status())
                .param("attempts", event.attempts())
                .param("availableAt", JdbcMappingSupport.timestamp(event.availableAt()))
                .update();
    }

    @Override
    public List<OutboxEvent> claimBatch(int limit) {
        return jdbcClient.sql("""
                        WITH claimed AS (
                            SELECT id FROM collector.outbox_event
                            WHERE (status IN ('PENDING','FAILED') AND available_at <= now())
                               OR (status = 'PUBLISHING' AND claimed_at < now() - interval '5 minutes')
                            ORDER BY created_at
                            FOR UPDATE SKIP LOCKED
                            LIMIT :limit
                        )
                        UPDATE collector.outbox_event
                        SET status = 'PUBLISHING', claimed_at = now(), attempts = attempts + 1
                        WHERE id IN (SELECT id FROM claimed)
                        RETURNING *
                        """)
                .param("limit", limit)
                .query(JdbcOutboxRepository::map)
                .list();
    }

    @Override
    public void markPublished(UUID id) {
        jdbcClient.sql("""
                        UPDATE collector.outbox_event
                        SET status = 'PUBLISHED', published_at = now(), last_error = NULL
                        WHERE id = :id
                        """)
                .param("id", id)
                .update();
    }

    @Override
    public void markFailed(UUID id, String errorMessage) {
        jdbcClient.sql("""
                        UPDATE collector.outbox_event
                        SET status = 'FAILED',
                            last_error = :errorMessage,
                            available_at = now() + LEAST(interval '5 minutes',
                                interval '2 seconds' * power(2, LEAST(attempts, 8)))
                        WHERE id = :id
                        """)
                .param("id", id)
                .param("errorMessage", errorMessage != null && errorMessage.length() > 2000
                        ? errorMessage.substring(0, 2000) : errorMessage)
                .update();
    }

    private static OutboxEvent map(ResultSet rs, int rowNum) throws SQLException {
        return new OutboxEvent(
                rs.getObject("id", UUID.class),
                rs.getString("aggregate_type"),
                rs.getString("aggregate_id"),
                rs.getString("topic"),
                rs.getString("partition_key"),
                rs.getString("event_type"),
                rs.getString("payload_json"),
                rs.getString("status"),
                rs.getInt("attempts"),
                JdbcMappingSupport.instant(rs, "available_at"),
                JdbcMappingSupport.instant(rs, "claimed_at"),
                JdbcMappingSupport.instant(rs, "published_at"),
                rs.getString("last_error"),
                JdbcMappingSupport.instant(rs, "created_at"));
    }
}
