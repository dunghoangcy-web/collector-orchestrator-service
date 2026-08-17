package vn.ebs.collector.orchestrator.infrastructure.persistence;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.application.port.out.ApiOperationRepository;
import vn.ebs.collector.orchestrator.domain.operation.ApiOperation;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

@Repository
public class JdbcApiOperationRepository implements ApiOperationRepository {

    private final JdbcClient jdbcClient;

    public JdbcApiOperationRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public Optional<ApiOperation> find(String operationType, String idempotencyKey) {
        return jdbcClient.sql("""
                        SELECT * FROM collector.api_operation WHERE operation_type = :operationType
                        AND idempotency_key = :idempotencyKey
                        """)
                .param("operationType", operationType)
                .param("idempotencyKey", idempotencyKey)
                .query(JdbcApiOperationRepository::map)
                .optional();
    }

    @Override
    public ApiOperation insert(ApiOperation operation) {
        return jdbcClient.sql("""
                        INSERT INTO collector.api_operation
                            (operation_type, idempotency_key, correlation_id, request_fingerprint, status, response_json)
                        VALUES
                            (:operationType, :idempotencyKey, :correlationId, :requestFingerprint, :status, :responseJson)
                        RETURNING *
                        """)
                .param("operationType", operation.operationType())
                .param("idempotencyKey", operation.idempotencyKey())
                .param("correlationId", operation.correlationId())
                .param("requestFingerprint", operation.requestFingerprint())
                .param("status", operation.status())
                .param("responseJson", PgJsonb.of(operation.responseJson()))
                .query(JdbcApiOperationRepository::map)
                .single();
    }

    private static ApiOperation map(ResultSet rs, int rowNum) throws SQLException {
        return new ApiOperation(
                rs.getObject("id", UUID.class),
                rs.getString("operation_type"),
                rs.getString("idempotency_key"),
                rs.getString("correlation_id"),
                rs.getString("request_fingerprint"),
                rs.getString("status"),
                rs.getString("response_json"),
                JdbcMappingSupport.instant(rs, "created_at"));
    }
}
