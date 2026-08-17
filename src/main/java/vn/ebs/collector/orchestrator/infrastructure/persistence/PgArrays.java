package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Array;
import java.util.List;

/**
 * Creates java.sql.Array values bound to the current (possibly transactional) connection —
 * JdbcClient has no built-in helper for PostgreSQL array parameters.
 */
@Component
public class PgArrays {

    private final JdbcTemplate jdbcTemplate;

    public PgArrays(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public Array textArray(List<String> values) {
        return jdbcTemplate.execute((ConnectionCallback<Array>) connection ->
                connection.createArrayOf("text", values.toArray()));
    }
}
