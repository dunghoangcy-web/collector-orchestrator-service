package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.source.CrawlMethod;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;
import vn.ebs.collector.orchestrator.domain.source.SourceType;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcSourceRepository implements SourceRepository {

    private final JdbcClient jdbcClient;
    private final PgArrays pgArrays;

    public JdbcSourceRepository(JdbcClient jdbcClient, PgArrays pgArrays) {
        this.jdbcClient = jdbcClient;
        this.pgArrays = pgArrays;
    }

    @Override
    public Source insert(Source source) {
        Array allowedDomains = pgArrays.textArray(source.allowedDomains());
        return jdbcClient.sql("""
                        INSERT INTO collector.source
                            (name, source_type, base_url, allowed_domains, status, crawl_method,
                             respect_robots_txt, allow_heuristic_fallback, objective,
                             default_priority, default_max_items, failure_threshold)
                        VALUES (:name, :sourceType, :baseUrl, :allowedDomains, :status, :crawlMethod,
                                :respectRobotsTxt, :allowHeuristicFallback, :objective,
                                :defaultPriority, :defaultMaxItems, :failureThreshold)
                        RETURNING *
                        """)
                .param("name", source.name())
                .param("sourceType", source.sourceType().name())
                .param("baseUrl", source.baseUrl())
                .param("allowedDomains", allowedDomains)
                .param("status", source.status().name())
                .param("crawlMethod", source.crawlMethod().name())
                .param("respectRobotsTxt", source.respectRobotsTxt())
                .param("allowHeuristicFallback", source.allowHeuristicFallback())
                .param("objective", source.objective())
                .param("defaultPriority", source.defaultPriority())
                .param("defaultMaxItems", source.defaultMaxItems())
                .param("failureThreshold", source.failureThreshold())
                .query(JdbcSourceRepository::map)
                .single();
    }

    @Override
    public Optional<Source> findById(UUID id) {
        return jdbcClient.sql("SELECT * FROM collector.source WHERE id = :id")
                .param("id", id)
                .query(JdbcSourceRepository::map)
                .optional();
    }

    @Override
    public Optional<Source> findByIdForUpdate(UUID id) {
        return jdbcClient.sql("SELECT * FROM collector.source WHERE id = :id FOR UPDATE")
                .param("id", id)
                .query(JdbcSourceRepository::map)
                .optional();
    }

    @Override
    public List<Source> list(SourceStatus statusFilter, int limit, int offset) {
        return jdbcClient.sql("""
                        SELECT * FROM collector.source
                        WHERE (:status::text IS NULL OR status = :status::text)
                        ORDER BY created_at DESC LIMIT :limit OFFSET :offset
                        """)
                .param("status", statusFilter != null ? statusFilter.name() : null)
                .param("limit", limit)
                .param("offset", offset)
                .query(JdbcSourceRepository::map)
                .list();
    }

    @Override
    public Source update(Source source) {
        Array allowedDomains = pgArrays.textArray(source.allowedDomains());
        return jdbcClient.sql("""
                        UPDATE collector.source
                        SET name = :name,
                            source_type = :sourceType,
                            base_url = :baseUrl,
                            allowed_domains = :allowedDomains,
                            crawl_method = :crawlMethod,
                            respect_robots_txt = :respectRobotsTxt,
                            allow_heuristic_fallback = :allowHeuristicFallback,
                            objective = :objective,
                            default_priority = :defaultPriority,
                            default_max_items = :defaultMaxItems,
                            failure_threshold = :failureThreshold,
                            updated_at = now()
                        WHERE id = :id
                        RETURNING *
                        """)
                .param("id", source.id())
                .param("name", source.name())
                .param("sourceType", source.sourceType().name())
                .param("baseUrl", source.baseUrl())
                .param("allowedDomains", allowedDomains)
                .param("crawlMethod", source.crawlMethod().name())
                .param("respectRobotsTxt", source.respectRobotsTxt())
                .param("allowHeuristicFallback", source.allowHeuristicFallback())
                .param("objective", source.objective())
                .param("defaultPriority", source.defaultPriority())
                .param("defaultMaxItems", source.defaultMaxItems())
                .param("failureThreshold", source.failureThreshold())
                .query(JdbcSourceRepository::map)
                .single();
    }

    @Override
    public boolean deleteById(UUID id) {
        try {
            return jdbcClient.sql("DELETE FROM collector.source WHERE id = :id")
                    .param("id", id)
                    .update() == 1;
        } catch (DataIntegrityViolationException e) {
            throw new OrchestratorException(OrchestratorErrorCode.SOURCE_HAS_HISTORY,
                    "Không thể xoá source đã có lịch sử thu thập (crawl job) — dùng /disable thay vì xoá");
        }
    }

    @Override
    public Optional<Source> incrementFailureCounter(UUID id) {
        return jdbcClient.sql("""
                        UPDATE collector.source
                        SET consecutive_job_failures = consecutive_job_failures + 1, updated_at = now()
                        WHERE id = :id
                        RETURNING *
                        """)
                .param("id", id)
                .query(JdbcSourceRepository::map)
                .optional();
    }

    @Override
    public void resetFailureCounter(UUID id) {
        jdbcClient.sql("""
                        UPDATE collector.source SET consecutive_job_failures = 0, updated_at = now()
                        WHERE id = :id AND consecutive_job_failures <> 0
                        """)
                .param("id", id)
                .update();
    }

    @Override
    public Source updateStatus(UUID id, SourceStatus newStatus, boolean resetFailureCounter) {
        return jdbcClient.sql("""
                        UPDATE collector.source
                        SET status = :status,
                            consecutive_job_failures = CASE WHEN :resetFailureCounter THEN 0 ELSE consecutive_job_failures END,
                            updated_at = now()
                        WHERE id = :id
                        RETURNING *
                        """)
                .param("id", id)
                .param("status", newStatus.name())
                .param("resetFailureCounter", resetFailureCounter)
                .query(JdbcSourceRepository::map)
                .single();
    }

    private static Source map(ResultSet rs, int rowNum) throws SQLException {
        return new Source(
                rs.getObject("id", UUID.class),
                rs.getString("name"),
                SourceType.valueOf(rs.getString("source_type")),
                rs.getString("base_url"),
                JdbcMappingSupport.stringList(rs, "allowed_domains"),
                SourceStatus.valueOf(rs.getString("status")),
                CrawlMethod.valueOf(rs.getString("crawl_method")),
                rs.getBoolean("respect_robots_txt"),
                rs.getBoolean("allow_heuristic_fallback"),
                rs.getString("objective"),
                rs.getInt("default_priority"),
                rs.getInt("default_max_items"),
                rs.getInt("consecutive_job_failures"),
                rs.getInt("failure_threshold"),
                JdbcMappingSupport.instant(rs, "created_at"),
                JdbcMappingSupport.instant(rs, "updated_at"));
    }
}
