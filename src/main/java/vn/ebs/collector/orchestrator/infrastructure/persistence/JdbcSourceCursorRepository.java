package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcSourceCursorRepository implements SourceCursorRepository {

    private final JdbcClient jdbcClient;

    public JdbcSourceCursorRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public Optional<SourceCursor> find(UUID sourceId, String targetId) {
        return jdbcClient.sql("""
                        SELECT * FROM collector.source_cursor WHERE source_id = :sourceId AND target_id = :targetId
                        """)
                .param("sourceId", sourceId)
                .param("targetId", targetId)
                .query(JdbcSourceCursorRepository::map)
                .optional();
    }

    @Override
    public void upsert(UUID sourceId, String targetId, String cursorValue, Integer profileVersion) {
        jdbcClient.sql("""
                        INSERT INTO collector.source_cursor (source_id, target_id, cursor_value, profile_version, updated_at)
                        VALUES (:sourceId, :targetId, :cursorValue, :profileVersion, now())
                        ON CONFLICT (source_id, target_id) DO UPDATE
                        SET cursor_value = EXCLUDED.cursor_value,
                            profile_version = EXCLUDED.profile_version,
                            updated_at = now()
                        """)
                .param("sourceId", sourceId)
                .param("targetId", targetId)
                .param("cursorValue", cursorValue)
                .param("profileVersion", profileVersion)
                .update();
    }

    @Override
    public void delete(UUID sourceId, String targetId) {
        jdbcClient.sql("DELETE FROM collector.source_cursor WHERE source_id = :sourceId AND target_id = :targetId")
                .param("sourceId", sourceId)
                .param("targetId", targetId)
                .update();
    }

    private static SourceCursor map(ResultSet rs, int rowNum) throws SQLException {
        return new SourceCursor(
                rs.getObject("source_id", UUID.class),
                rs.getString("target_id"),
                rs.getString("cursor_value"),
                JdbcMappingSupport.nullableInt(rs, "profile_version"),
                JdbcMappingSupport.instant(rs, "updated_at"));
    }
}
