package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.SourceStatusHistoryRepository;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceStatusHistory;
import vn.ebs.collector.orchestrator.domain.source.StatusChangeReason;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

@Repository
public class JdbcSourceStatusHistoryRepository implements SourceStatusHistoryRepository {

    private final JdbcClient jdbcClient;

    public JdbcSourceStatusHistoryRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public SourceStatusHistory insert(SourceStatusHistory entry) {
        return jdbcClient.sql("""
                        INSERT INTO collector.source_status_history
                            (source_id, from_status, to_status, reason, actor, note)
                        VALUES (:sourceId, :fromStatus, :toStatus, :reason, :actor, :note)
                        RETURNING *
                        """)
                .param("sourceId", entry.sourceId())
                .param("fromStatus", entry.fromStatus() != null ? entry.fromStatus().name() : null)
                .param("toStatus", entry.toStatus().name())
                .param("reason", entry.reason().name())
                .param("actor", entry.actor())
                .param("note", entry.note())
                .query(JdbcSourceStatusHistoryRepository::map)
                .single();
    }

    @Override
    public List<SourceStatusHistory> listBySource(UUID sourceId, int limit, int offset) {
        return jdbcClient.sql("""
                        SELECT * FROM collector.source_status_history
                        WHERE source_id = :sourceId
                        ORDER BY created_at DESC, id DESC
                        LIMIT :limit OFFSET :offset
                        """)
                .param("sourceId", sourceId)
                .param("limit", limit)
                .param("offset", offset)
                .query(JdbcSourceStatusHistoryRepository::map)
                .list();
    }

    private static SourceStatusHistory map(ResultSet rs, int rowNum) throws SQLException {
        String fromStatus = rs.getString("from_status");
        return new SourceStatusHistory(
                rs.getObject("id", UUID.class),
                rs.getObject("source_id", UUID.class),
                fromStatus != null ? SourceStatus.valueOf(fromStatus) : null,
                SourceStatus.valueOf(rs.getString("to_status")),
                StatusChangeReason.valueOf(rs.getString("reason")),
                rs.getString("actor"),
                rs.getString("note"),
                JdbcMappingSupport.instant(rs, "created_at"));
    }
}
