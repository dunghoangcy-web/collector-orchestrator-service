package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.domain.job.AttemptStatus;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcJobAttemptRepository implements JobAttemptRepository {

    private final JdbcClient jdbcClient;

    public JdbcJobAttemptRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public void insert(JobAttempt attempt) {
        jdbcClient.sql("""
                        INSERT INTO collector.job_attempt
                            (execution_id, job_id, attempt_no, command_id, route, site_profile_id,
                             site_profile_version, correlation_id, request_json, status,
                             deadline_at, dispatched_at, created_at)
                        VALUES
                            (:executionId, :jobId, :attemptNo, :commandId, :route, :siteProfileId,
                             :siteProfileVersion, :correlationId, :requestJson, :status,
                             :deadlineAt, :dispatchedAt, :createdAt)
                        """)
                .param("executionId", attempt.executionId())
                .param("jobId", attempt.jobId())
                .param("attemptNo", attempt.attemptNo())
                .param("commandId", attempt.commandId())
                .param("route", attempt.route().name())
                .param("siteProfileId", attempt.siteProfileId())
                .param("siteProfileVersion", attempt.siteProfileVersion())
                .param("correlationId", attempt.correlationId())
                .param("requestJson", PgJsonb.of(attempt.requestJson()))
                .param("status", attempt.status().name())
                .param("deadlineAt", JdbcMappingSupport.timestamp(attempt.deadlineAt()))
                .param("dispatchedAt", JdbcMappingSupport.timestamp(attempt.dispatchedAt()))
                .param("createdAt", JdbcMappingSupport.timestamp(attempt.createdAt()))
                .update();
    }

    @Override
    public Optional<JobAttempt> findByExecutionId(UUID executionId) {
        return jdbcClient.sql("SELECT * FROM collector.job_attempt WHERE execution_id = :executionId")
                .param("executionId", executionId)
                .query(JdbcJobAttemptRepository::map)
                .optional();
    }

    @Override
    public List<JobAttempt> findByJobId(UUID jobId) {
        return jdbcClient.sql("SELECT * FROM collector.job_attempt WHERE job_id = :jobId ORDER BY attempt_no")
                .param("jobId", jobId)
                .query(JdbcJobAttemptRepository::map)
                .list();
    }

    @Override
    public void applySummary(UUID executionId, AttemptStatus status, String summaryJson, String nextCursor,
                              String errorCode, String errorMessage, Boolean retryable, Integer retryAfterSeconds,
                              String observedCollectorVersion, Instant completedAt) {
        jdbcClient.sql("""
                        UPDATE collector.job_attempt
                        SET status = :status,
                            summary_json = :summaryJson,
                            next_cursor = :nextCursor,
                            error_code = :errorCode,
                            error_message = :errorMessage,
                            retryable = :retryable,
                            retry_after_seconds = :retryAfterSeconds,
                            observed_collector_version = :observedCollectorVersion,
                            completed_at = :completedAt
                        WHERE execution_id = :executionId
                        """)
                .param("executionId", executionId)
                .param("status", status.name())
                .param("summaryJson", PgJsonb.of(summaryJson))
                .param("nextCursor", nextCursor)
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .param("retryable", retryable)
                .param("retryAfterSeconds", retryAfterSeconds)
                .param("observedCollectorVersion", observedCollectorVersion)
                .param("completedAt", JdbcMappingSupport.timestamp(completedAt))
                .update();
    }

    @Override
    public Optional<JobAttempt> claimOneTimedOut(long graceSeconds) {
        return jdbcClient.sql("""
                        WITH claimed AS (
                            SELECT a.execution_id FROM collector.job_attempt a
                            WHERE a.status IN ('DISPATCHED','RUNNING')
                              AND a.deadline_at < now() - make_interval(secs => :graceSeconds)
                            ORDER BY a.deadline_at ASC
                            FOR UPDATE OF a SKIP LOCKED
                            LIMIT 1
                        )
                        UPDATE collector.job_attempt
                        SET status = 'TIMED_OUT', completed_at = now()
                        WHERE execution_id IN (SELECT execution_id FROM claimed)
                        RETURNING *
                        """)
                .param("graceSeconds", (double) graceSeconds)
                .query(JdbcJobAttemptRepository::map)
                .optional();
    }

    private static JobAttempt map(ResultSet rs, int rowNum) throws SQLException {
        return new JobAttempt(
                rs.getObject("execution_id", UUID.class),
                rs.getObject("job_id", UUID.class),
                rs.getInt("attempt_no"),
                rs.getObject("command_id", UUID.class),
                CollectorRoute.valueOf(rs.getString("route")),
                rs.getObject("site_profile_id", UUID.class),
                JdbcMappingSupport.nullableInt(rs, "site_profile_version"),
                rs.getString("correlation_id"),
                rs.getString("request_json"),
                AttemptStatus.valueOf(rs.getString("status")),
                rs.getString("summary_json"),
                rs.getString("next_cursor"),
                rs.getString("error_code"),
                rs.getString("error_message"),
                JdbcMappingSupport.nullableBoolean(rs, "retryable"),
                JdbcMappingSupport.nullableInt(rs, "retry_after_seconds"),
                rs.getString("observed_collector_version"),
                JdbcMappingSupport.instant(rs, "deadline_at"),
                JdbcMappingSupport.instant(rs, "dispatched_at"),
                JdbcMappingSupport.instant(rs, "completed_at"),
                JdbcMappingSupport.instant(rs, "created_at"));
    }
}
