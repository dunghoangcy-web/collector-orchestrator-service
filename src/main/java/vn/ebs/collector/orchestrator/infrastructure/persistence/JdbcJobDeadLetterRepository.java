package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.JobDeadLetterRepository;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.job.retry.GiveUpReason;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcJobDeadLetterRepository implements JobDeadLetterRepository {

    private final JdbcClient jdbcClient;

    public JdbcJobDeadLetterRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public JobDeadLetter open(JobDeadLetter entry) {
        jdbcClient.sql("""
                        INSERT INTO collector.job_dead_letter
                            (job_id, source_id, route, reason_code, error_code, error_message, attempts,
                             last_execution_id, correlation_id, last_summary_json)
                        VALUES
                            (:jobId, :sourceId, :route, :reasonCode, :errorCode, :errorMessage, :attempts,
                             :lastExecutionId, :correlationId, :lastSummaryJson)
                        ON CONFLICT (job_id) DO NOTHING
                        """)
                .param("jobId", entry.jobId())
                .param("sourceId", entry.sourceId())
                .param("route", entry.route().name())
                .param("reasonCode", entry.reasonCode().name())
                .param("errorCode", entry.errorCode())
                .param("errorMessage", entry.errorMessage())
                // A dispatch can fail before an execution exists. It is still the
                // first delivery attempt from an operator's perspective and the DB
                // contract deliberately disallows zero attempts.
                .param("attempts", Math.max(1, entry.attempts()))
                .param("lastExecutionId", entry.lastExecutionId())
                .param("correlationId", entry.correlationId())
                .param("lastSummaryJson", entry.lastSummaryJson() != null ? PgJsonb.of(entry.lastSummaryJson()) : null)
                .update();

        return jdbcClient.sql("SELECT * FROM collector.job_dead_letter WHERE job_id = :jobId")
                .param("jobId", entry.jobId())
                .query(JdbcJobDeadLetterRepository::map)
                .single();
    }

    @Override
    public Optional<JobDeadLetter> findById(UUID id) {
        return jdbcClient.sql("SELECT * FROM collector.job_dead_letter WHERE id = :id")
                .param("id", id)
                .query(JdbcJobDeadLetterRepository::map)
                .optional();
    }

    @Override
    public List<JobDeadLetter> list(DeadLetterStatus status, int limit, int offset) {
        return jdbcClient.sql("""
                        SELECT * FROM collector.job_dead_letter
                        WHERE (:status::text IS NULL OR status = :status::text)
                        ORDER BY created_at DESC LIMIT :limit OFFSET :offset
                        """)
                .param("status", status != null ? status.name() : null)
                .param("limit", limit)
                .param("offset", offset)
                .query(JdbcJobDeadLetterRepository::map)
                .list();
    }

    @Override
    public JobDeadLetter markRedriven(UUID id, UUID redrivenJobId, String resolvedBy, String resolvedNote, Instant resolvedAt) {
        return jdbcClient.sql("""
                        UPDATE collector.job_dead_letter
                        SET status = 'REDRIVEN',
                            redriven_job_id = :redrivenJobId,
                            resolved_by = :resolvedBy,
                            resolved_note = :resolvedNote,
                            resolved_at = :resolvedAt,
                            updated_at = now()
                        WHERE id = :id AND status = 'OPEN'
                        RETURNING *
                        """)
                .param("id", id)
                .param("redrivenJobId", redrivenJobId)
                .param("resolvedBy", resolvedBy)
                .param("resolvedNote", resolvedNote)
                .param("resolvedAt", JdbcMappingSupport.timestamp(resolvedAt))
                .query(JdbcJobDeadLetterRepository::map)
                .optional()
                .orElseThrow(() -> new IllegalStateException(
                        "Không thể redrive dead-letter %s: không tồn tại hoặc không còn ở trạng thái OPEN".formatted(id)));
    }

    @Override
    public JobDeadLetter markDismissed(UUID id, String resolvedBy, String resolvedNote, Instant resolvedAt) {
        return jdbcClient.sql("""
                        UPDATE collector.job_dead_letter
                        SET status = 'DISMISSED',
                            resolved_by = :resolvedBy,
                            resolved_note = :resolvedNote,
                            resolved_at = :resolvedAt,
                            updated_at = now()
                        WHERE id = :id AND status = 'OPEN'
                        RETURNING *
                        """)
                .param("id", id)
                .param("resolvedBy", resolvedBy)
                .param("resolvedNote", resolvedNote)
                .param("resolvedAt", JdbcMappingSupport.timestamp(resolvedAt))
                .query(JdbcJobDeadLetterRepository::map)
                .optional()
                .orElseThrow(() -> new IllegalStateException(
                        "Không thể dismiss dead-letter %s: không tồn tại hoặc không còn ở trạng thái OPEN".formatted(id)));
    }

    private static JobDeadLetter map(ResultSet rs, int rowNum) throws SQLException {
        return new JobDeadLetter(
                rs.getObject("id", UUID.class),
                rs.getObject("job_id", UUID.class),
                rs.getObject("source_id", UUID.class),
                CollectorRoute.valueOf(rs.getString("route")),
                GiveUpReason.valueOf(rs.getString("reason_code")),
                rs.getString("error_code"),
                rs.getString("error_message"),
                rs.getInt("attempts"),
                rs.getObject("last_execution_id", UUID.class),
                rs.getString("correlation_id"),
                rs.getString("last_summary_json"),
                DeadLetterStatus.valueOf(rs.getString("status")),
                rs.getObject("redriven_job_id", UUID.class),
                rs.getString("resolved_by"),
                rs.getString("resolved_note"),
                JdbcMappingSupport.instant(rs, "resolved_at"),
                JdbcMappingSupport.instant(rs, "created_at"),
                JdbcMappingSupport.instant(rs, "updated_at"));
    }
}
