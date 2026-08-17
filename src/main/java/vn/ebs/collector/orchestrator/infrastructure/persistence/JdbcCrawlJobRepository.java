package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.domain.job.CollectorRoute;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.ExecutionOutcome;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcCrawlJobRepository implements CrawlJobRepository {

    private final JdbcClient jdbcClient;

    public JdbcCrawlJobRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public CrawlJob insert(CrawlJob job) {
        return jdbcClient.sql("""
                        INSERT INTO collector.crawl_job
                            (source_id, job_type, route, mode, status, priority, max_items,
                             window_start, window_end, deadline_seconds, correlation_id, requested_by,
                             attempt_count, max_attempts, defer_count, available_at,
                             items_discovered, items_crawled, items_published, items_duplicate, items_failed,
                             last_error_code, last_error_message, queued_at, started_at, finished_at)
                        VALUES
                            (:sourceId, :jobType, :route, :mode, :status, :priority, :maxItems,
                             :windowStart, :windowEnd, :deadlineSeconds, :correlationId, :requestedBy,
                             :attemptCount, :maxAttempts, :deferCount, :availableAt,
                             :itemsDiscovered, :itemsCrawled, :itemsPublished, :itemsDuplicate, :itemsFailed,
                             :lastErrorCode, :lastErrorMessage, :queuedAt, :startedAt, :finishedAt)
                        RETURNING *
                        """)
                .param("sourceId", job.sourceId())
                .param("jobType", job.jobType().name())
                .param("route", job.route().name())
                .param("mode", job.mode().name())
                .param("status", job.status().name())
                .param("priority", job.priority())
                .param("maxItems", job.maxItems())
                .param("windowStart", JdbcMappingSupport.timestamp(job.windowStart()))
                .param("windowEnd", JdbcMappingSupport.timestamp(job.windowEnd()))
                .param("deadlineSeconds", job.deadlineSeconds())
                .param("correlationId", job.correlationId())
                .param("requestedBy", job.requestedBy())
                .param("attemptCount", job.attemptCount())
                .param("maxAttempts", job.maxAttempts())
                .param("deferCount", job.deferCount())
                .param("availableAt", JdbcMappingSupport.timestamp(job.availableAt()))
                .param("itemsDiscovered", job.itemsDiscovered())
                .param("itemsCrawled", job.itemsCrawled())
                .param("itemsPublished", job.itemsPublished())
                .param("itemsDuplicate", job.itemsDuplicate())
                .param("itemsFailed", job.itemsFailed())
                .param("lastErrorCode", job.lastErrorCode())
                .param("lastErrorMessage", job.lastErrorMessage())
                .param("queuedAt", JdbcMappingSupport.timestamp(job.queuedAt()))
                .param("startedAt", JdbcMappingSupport.timestamp(job.startedAt()))
                .param("finishedAt", JdbcMappingSupport.timestamp(job.finishedAt()))
                .query(JdbcCrawlJobRepository::map)
                .single();
    }

    @Override
    public Optional<CrawlJob> findById(UUID jobId) {
        return jdbcClient.sql("SELECT * FROM collector.crawl_job WHERE job_id = :jobId")
                .param("jobId", jobId)
                .query(JdbcCrawlJobRepository::map)
                .optional();
    }

    @Override
    public List<CrawlJob> claimForDispatch(int limit) {
        return jdbcClient.sql("""
                        WITH claimed AS (
                            SELECT j.job_id FROM collector.crawl_job j
                            WHERE j.status = 'QUEUED' AND j.available_at <= now()
                              AND EXISTS (
                                  SELECT 1 FROM collector.source s
                                  WHERE s.id = j.source_id AND s.status = 'ACTIVE'
                              )
                            ORDER BY j.priority ASC, j.available_at ASC, j.created_at ASC
                            FOR UPDATE OF j SKIP LOCKED
                            LIMIT :limit
                        )
                        UPDATE collector.crawl_job
                        SET status = 'DISPATCHED', updated_at = now()
                        WHERE job_id IN (SELECT job_id FROM claimed)
                        RETURNING *
                        """)
                .param("limit", limit)
                .query(JdbcCrawlJobRepository::map)
                .list();
    }

    @Override
    public Optional<CrawlJob> deferAfterDispatchFailure(UUID jobId, String errorCode, String errorMessage, Duration retryDelay) {
        return jdbcClient.sql("""
                        UPDATE collector.crawl_job
                        SET status = 'QUEUED',
                            available_at = now() + make_interval(secs => :retryDelaySeconds),
                            defer_count = defer_count + 1,
                            last_error_code = :errorCode,
                            last_error_message = :errorMessage,
                            updated_at = now()
                        WHERE job_id = :jobId
                        RETURNING *
                        """)
                .param("jobId", jobId)
                .param("retryDelaySeconds", (double) retryDelay.toSeconds())
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .query(JdbcCrawlJobRepository::map)
                .optional();
    }

    @Override
    public void markAttemptDispatched(UUID jobId, int attemptNo, Instant startedAt) {
        jdbcClient.sql("""
                        UPDATE collector.crawl_job
                        SET started_at = COALESCE(started_at, :startedAt), attempt_count = :attemptNo, updated_at = now()
                        WHERE job_id = :jobId
                        """)
                .param("jobId", jobId)
                .param("attemptNo", attemptNo)
                .param("startedAt", JdbcMappingSupport.timestamp(startedAt))
                .update();
    }

    @Override
    public Optional<CrawlJob> applyAttemptOutcome(UUID jobId, CrawlJobStatus newStatus, ExecutionOutcome delta,
                                                  String errorCode, String errorMessage, boolean terminal,
                                                  Instant occurredAt) {
        return jdbcClient.sql("""
                        UPDATE collector.crawl_job
                        SET status = :status,
                            items_discovered = items_discovered + :discovered,
                            items_crawled = items_crawled + :crawled,
                            items_published = items_published + :published,
                            items_duplicate = items_duplicate + :duplicate,
                            items_failed = items_failed + :failed,
                            last_error_code = :errorCode,
                            last_error_message = :errorMessage,
                            finished_at = CASE WHEN :terminal THEN :occurredAt ELSE finished_at END,
                            updated_at = now()
                        WHERE job_id = :jobId
                          AND status IN ('DISPATCHED','RUNNING')
                        RETURNING *
                        """)
                .param("jobId", jobId)
                .param("status", newStatus.name())
                .param("discovered", delta.discovered())
                .param("crawled", delta.crawled())
                .param("published", delta.published())
                .param("duplicate", delta.duplicate())
                .param("failed", delta.failed())
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .param("terminal", terminal)
                .param("occurredAt", JdbcMappingSupport.timestamp(occurredAt))
                .query(JdbcCrawlJobRepository::map)
                .optional();
    }

    @Override
    public Optional<CrawlJob> requeueForRetry(UUID jobId, String errorCode, String errorMessage, Duration retryDelay) {
        return jdbcClient.sql("""
                        UPDATE collector.crawl_job
                        SET status = 'QUEUED',
                            available_at = now() + make_interval(secs => :retryDelaySeconds),
                            last_error_code = :errorCode,
                            last_error_message = :errorMessage,
                            updated_at = now()
                        WHERE job_id = :jobId
                          AND status IN ('DISPATCHED','RUNNING')
                        RETURNING *
                        """)
                .param("jobId", jobId)
                .param("retryDelaySeconds", (double) retryDelay.toSeconds())
                .param("errorCode", errorCode)
                .param("errorMessage", errorMessage)
                .query(JdbcCrawlJobRepository::map)
                .optional();
    }

    @Override
    public Optional<CrawlJob> cancel(UUID jobId, String note, Instant occurredAt) {
        return jdbcClient.sql("""
                        UPDATE collector.crawl_job
                        SET status = 'CANCELLED',
                            last_error_message = COALESCE(:note, last_error_message),
                            finished_at = :occurredAt,
                            updated_at = now()
                        WHERE job_id = :jobId
                          AND status IN ('QUEUED','DISPATCHED','RUNNING')
                        RETURNING *
                        """)
                .param("jobId", jobId)
                .param("note", note)
                .param("occurredAt", JdbcMappingSupport.timestamp(occurredAt))
                .query(JdbcCrawlJobRepository::map)
                .optional();
    }

    @Override
    public List<CrawlJob> findOrphanedDispatches(Duration olderThan) {
        return jdbcClient.sql("""
                        SELECT j.* FROM collector.crawl_job j
                        WHERE j.status = 'DISPATCHED'
                          AND j.updated_at < now() - make_interval(secs => :olderThanSeconds)
                          AND NOT EXISTS (
                              SELECT 1 FROM collector.job_attempt a
                              WHERE a.job_id = j.job_id AND a.status IN ('DISPATCHED','RUNNING')
                          )
                        ORDER BY j.updated_at ASC
                        """)
                .param("olderThanSeconds", (double) olderThan.toSeconds())
                .query(JdbcCrawlJobRepository::map)
                .list();
    }

    @Override
    public List<CrawlJob> listBySource(UUID sourceId, int limit, int offset) {
        return jdbcClient.sql("""
                        SELECT * FROM collector.crawl_job WHERE source_id = :sourceId
                        ORDER BY created_at DESC LIMIT :limit OFFSET :offset
                        """)
                .param("sourceId", sourceId)
                .param("limit", limit)
                .param("offset", offset)
                .query(JdbcCrawlJobRepository::map)
                .list();
    }

    private static CrawlJob map(ResultSet rs, int rowNum) throws SQLException {
        return new CrawlJob(
                rs.getObject("job_id", UUID.class),
                rs.getObject("source_id", UUID.class),
                CrawlJobType.valueOf(rs.getString("job_type")),
                CollectorRoute.valueOf(rs.getString("route")),
                CrawlJobMode.valueOf(rs.getString("mode")),
                CrawlJobStatus.valueOf(rs.getString("status")),
                rs.getInt("priority"),
                JdbcMappingSupport.nullableInt(rs, "max_items"),
                JdbcMappingSupport.instant(rs, "window_start"),
                JdbcMappingSupport.instant(rs, "window_end"),
                rs.getInt("deadline_seconds"),
                rs.getString("correlation_id"),
                rs.getString("requested_by"),
                rs.getInt("attempt_count"),
                rs.getInt("max_attempts"),
                rs.getInt("defer_count"),
                JdbcMappingSupport.instant(rs, "available_at"),
                rs.getInt("items_discovered"),
                rs.getInt("items_crawled"),
                rs.getInt("items_published"),
                rs.getInt("items_duplicate"),
                rs.getInt("items_failed"),
                rs.getString("last_error_code"),
                rs.getString("last_error_message"),
                JdbcMappingSupport.instant(rs, "queued_at"),
                JdbcMappingSupport.instant(rs, "started_at"),
                JdbcMappingSupport.instant(rs, "finished_at"),
                JdbcMappingSupport.instant(rs, "created_at"),
                JdbcMappingSupport.instant(rs, "updated_at"));
    }
}
