package vn.ebs.collector.orchestrator.sourceaccess.infrastructure;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import vn.ebs.collector.orchestrator.sourceaccess.application.*;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessLease;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessProfile;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessSession;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;

@Repository
public class JdbcAccessAllocationRepository implements AccessAllocationRepository {
    private final JdbcClient jdbc;

    public JdbcAccessAllocationRepository(JdbcClient jdbc) { this.jdbc = jdbc; }

    @Override
    public Optional<AccessLease> findByExecutionId(UUID executionId) {
        return jdbc.sql("SELECT * FROM collector.access_lease WHERE execution_id=:id")
                .param("id", executionId).query(JdbcAccessAllocationRepository::mapLease).optional();
    }

    @Override
    public List<AllocationCandidate> lockCandidates(AllocationRequest request, Instant now) {
        return jdbc.sql("""
                SELECT p.*, COALESCE(b.priority, 2147483647) AS binding_priority,
                       s.id AS s_id, s.profile_id AS s_profile_id, s.session_version AS s_version,
                       s.artifact_type AS s_artifact_type, s.artifact_version AS s_artifact_version,
                       s.content_type AS s_content_type, s.secret_ref AS s_secret_ref,
                       s.auth_status AS s_auth_status, s.health_status AS s_health_status,
                       s.validated_at AS s_validated_at, s.expires_at AS s_expires_at,
                       s.is_current AS s_is_current, s.replaced_by_id AS s_replaced_by_id,
                       s.created_at AS s_created_at,
                       (SELECT count(*) FROM collector.access_lease l
                         WHERE l.profile_id=p.id AND l.status IN ('PENDING','ACTIVE') AND l.expires_at>:now) AS active_profile_leases,
                       (SELECT count(*) FROM collector.access_lease l
                         WHERE l.session_id=s.id AND l.status IN ('PENDING','ACTIVE') AND l.expires_at>:now) AS active_session_leases
                FROM collector.access_profile p
                JOIN collector.access_account a ON a.id=p.account_id
                LEFT JOIN collector.source_access_binding b
                  ON b.profile_id=p.id AND b.source_id=:sourceId AND b.enabled=true
                LEFT JOIN collector.access_session s ON s.profile_id=p.id AND s.is_current=true
                LEFT JOIN collector.access_credential c ON c.id=p.credential_id
                WHERE a.enabled=true
                  AND p.provider=:provider
                  AND p.auth_type=:authType
                  AND (p.auth_type<>'API_KEY' OR
                       (c.id IS NOT NULL AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>:now)))
                  AND (:pinned::uuid IS NULL OR p.id=:pinned::uuid)
                ORDER BY b.priority, p.last_allocated_at NULLS FIRST, p.id
                FOR UPDATE OF p
                """).param("sourceId", request.sourceId())
                .param("provider", request.provider().name())
                .param("authType", request.authType().name())
                .param("pinned", request.pinnedProfileId())
                .param("now", timestamp(now))
                .query(JdbcAccessAllocationRepository::mapCandidate).list();
    }

    @Override
    public Optional<AccessLease> tryInsertLease(AllocationRequest request, AllocationCandidate candidate, Instant now) {
        AccessProfile profile = candidate.profile();
        UUID sessionId = candidate.currentSession() == null ? null : candidate.currentSession().id();
        Integer activeProfile = jdbc.sql("""
                SELECT count(*) FROM collector.access_lease
                WHERE profile_id=:profile AND status IN ('PENDING','ACTIVE') AND expires_at>:now
                """).param("profile", profile.id()).param("now", timestamp(now)).query(Integer.class).single();
        if (activeProfile >= profile.maxConcurrency()) return Optional.empty();
        if (sessionId != null) {
            Integer activeSession = jdbc.sql("""
                    SELECT count(*) FROM collector.access_lease
                    WHERE session_id=:session AND status IN ('PENDING','ACTIVE') AND expires_at>:now
                    """).param("session", sessionId).param("now", timestamp(now)).query(Integer.class).single();
            if (activeSession >= 1) return Optional.empty();
        }
        AccessLease lease = jdbc.sql("""
                INSERT INTO collector.access_lease
                    (profile_id,session_id,credential_id,source_id,job_id,execution_id,holder,status,issued_at,expires_at)
                VALUES (:profile,:session,:credential,:source,:job,:execution,:holder,'PENDING',:now,:expires)
                ON CONFLICT (execution_id) DO NOTHING RETURNING *
                """).param("profile", profile.id()).param("session", sessionId)
                .param("credential", profile.credentialId()).param("source", request.sourceId())
                .param("job", request.jobId()).param("execution", request.executionId())
                .param("holder", request.holder()).param("now", timestamp(now))
                .param("expires", timestamp(now.plus(request.leaseTtl())))
                .query(JdbcAccessAllocationRepository::mapLease).optional().orElse(null);
        if (lease != null) {
            jdbc.sql("UPDATE collector.access_profile SET last_allocated_at=:now, version=version+1, updated_at=:now WHERE id=:id")
                    .param("now", timestamp(now)).param("id", profile.id()).update();
        }
        return Optional.ofNullable(lease);
    }

    @Override
    public Optional<AccessLease> findLease(UUID leaseId) {
        return jdbc.sql("SELECT * FROM collector.access_lease WHERE id=:id")
                .param("id", leaseId).query(JdbcAccessAllocationRepository::mapLease).optional();
    }

    @Override
    public boolean activate(UUID leaseId, String holder, long version, Instant now) {
        return jdbc.sql("""
                UPDATE collector.access_lease SET status='ACTIVE', activated_at=COALESCE(activated_at,:now),
                    version=version+1 WHERE id=:id AND holder=:holder AND version=:version
                    AND status IN ('PENDING','ACTIVE') AND expires_at>:now
                """).param("id", leaseId).param("holder", holder).param("version", version)
                .param("now", timestamp(now)).update() == 1;
    }

    @Override
    public boolean heartbeat(UUID executionId, String holder, Instant now, Instant expiresAt) {
        int attemptChanged=jdbc.sql("""
                UPDATE collector.job_attempt SET last_heartbeat_at=:now
                WHERE execution_id=:execution AND status IN ('DISPATCHED','RUNNING')
                """).param("now",timestamp(now)).param("execution",executionId).update();
        if (attemptChanged != 1) return false;
        return jdbc.sql("""
                UPDATE collector.access_lease l SET last_heartbeat_at=:now, expires_at=:expires, version=version+1
                WHERE l.execution_id=:execution AND l.holder=:holder AND l.status IN ('PENDING','ACTIVE')
                  AND EXISTS (SELECT 1 FROM collector.job_attempt a WHERE a.execution_id=l.execution_id
                              AND a.status IN ('DISPATCHED','RUNNING'))
                """).param("now", timestamp(now)).param("expires", timestamp(expiresAt)).param("execution", executionId)
                .param("holder", holder).update() == 1;
    }

    @Override
    public boolean release(UUID leaseId, String holder, String reason, Instant now) {
        return jdbc.sql("""
                UPDATE collector.access_lease SET status='RELEASED', released_at=:now,
                    release_reason=:reason, version=version+1
                WHERE id=:id AND holder=:holder AND status IN ('PENDING','ACTIVE')
                """).param("id", leaseId).param("holder", holder).param("reason", reason)
                .param("now", timestamp(now)).update() == 1;
    }

    @Override
    public int expireDue(Instant now) {
        return jdbc.sql("""
                UPDATE collector.access_lease SET status='EXPIRED', released_at=:now,
                    release_reason='TTL_EXPIRED', version=version+1
                WHERE status IN ('PENDING','ACTIVE') AND expires_at<=:now
                """).param("now", timestamp(now)).update();
    }

    private static AllocationCandidate mapCandidate(ResultSet rs, int row) throws SQLException {
        AccessProfile profile = new AccessProfile(
                rs.getObject("id", UUID.class), rs.getObject("account_id", UUID.class), rs.getString("name"),
                Provider.valueOf(rs.getString("provider")), AuthType.valueOf(rs.getString("auth_type")),
                rs.getObject("credential_id", UUID.class), LifecycleStatus.valueOf(rs.getString("lifecycle_status")),
                HealthStatus.valueOf(rs.getString("health_status")), instant(rs, "cooldown_until"),
                rs.getInt("max_concurrency"), rs.getString("quota_policy"), instant(rs, "last_allocated_at"),
                rs.getLong("version"), instant(rs, "created_at"), instant(rs, "updated_at"));
        UUID sessionId = rs.getObject("s_id", UUID.class);
        AccessSession session = sessionId == null ? null : new AccessSession(
                sessionId, rs.getObject("s_profile_id", UUID.class), rs.getInt("s_version"),
                ArtifactType.valueOf(rs.getString("s_artifact_type")), rs.getInt("s_artifact_version"),
                rs.getString("s_content_type"), rs.getString("s_secret_ref"), AuthStatus.valueOf(rs.getString("s_auth_status")),
                HealthStatus.valueOf(rs.getString("s_health_status")), instant(rs,"s_validated_at"), instant(rs,"s_expires_at"),
                rs.getBoolean("s_is_current"), rs.getObject("s_replaced_by_id", UUID.class), instant(rs,"s_created_at"));
        return new AllocationCandidate(profile, session, rs.getInt("binding_priority"),
                rs.getInt("active_profile_leases"), rs.getInt("active_session_leases"));
    }

    private static AccessLease mapLease(ResultSet rs, int row) throws SQLException {
        return new AccessLease(rs.getObject("id", UUID.class), rs.getObject("profile_id", UUID.class),
                rs.getObject("session_id", UUID.class), rs.getObject("credential_id", UUID.class),
                rs.getObject("source_id", UUID.class), rs.getObject("job_id", UUID.class),
                rs.getObject("execution_id", UUID.class), rs.getString("holder"), LeaseStatus.valueOf(rs.getString("status")),
                instant(rs,"issued_at"), instant(rs,"activated_at"), instant(rs,"expires_at"),
                instant(rs,"last_heartbeat_at"), instant(rs,"released_at"), rs.getString("release_reason"), rs.getLong("version"));
    }

    private static Instant instant(ResultSet rs, String name) throws SQLException {
        var value = rs.getTimestamp(name);
        return value == null ? null : value.toInstant();
    }

    private static java.sql.Timestamp timestamp(Instant value) {
        return value == null ? null : java.sql.Timestamp.from(value);
    }
}
