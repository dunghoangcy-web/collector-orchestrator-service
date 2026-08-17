package vn.ebs.collector.orchestrator.sourceaccess.application;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.sourceaccess.config.SourceAccessProperties;

import java.util.UUID;

@Service
public class AccessGrantService {
    private final JdbcClient jdbc;
    private final SecretStore secretStore;
    private final AccessAllocationService allocationService;
    private final SourceAccessProperties properties;

    public AccessGrantService(JdbcClient jdbc, SecretStore secretStore,
                              AccessAllocationService allocationService, SourceAccessProperties properties) {
        this.jdbc=jdbc; this.secretStore=secretStore; this.allocationService=allocationService; this.properties=properties;
    }

    public Grant grant(UUID leaseId, UUID executionId, String holder) {
        GrantTarget target = jdbc.sql("""
                SELECT l.version,COALESCE(s.secret_ref,c.secret_ref) secret_ref,
                       COALESCE(s.secret_version,c.secret_version) secret_version,
                       p.auth_type,COALESCE(s.artifact_type,c.credential_type) material_type,
                       COALESCE(s.artifact_version,1) material_version,p.access_config::text
                FROM collector.access_lease l JOIN collector.access_profile p ON p.id=l.profile_id
                LEFT JOIN collector.access_session s ON s.id=l.session_id
                LEFT JOIN collector.access_credential c ON c.id=l.credential_id
                WHERE l.id=:lease AND l.execution_id=:execution AND l.holder=:holder
                  AND l.status IN ('PENDING','ACTIVE') AND l.expires_at>now()
                """).param("lease",leaseId).param("execution",executionId).param("holder",holder)
                .query((rs,n)->new GrantTarget(rs.getLong("version"),rs.getString("secret_ref"),
                        rs.getInt("secret_version"),rs.getString("auth_type"),rs.getString("material_type"),
                        rs.getInt("material_version"),rs.getString("access_config"))).optional()
                .orElseThrow(()->new IllegalArgumentException("Lease không hợp lệ hoặc đã hết hạn"));
        if (!allocationService.activate(leaseId,holder,target.leaseVersion())) {
            throw new IllegalStateException("Lease thay đổi trong lúc cấp grant");
        }
        SecretStore.WrappedSecret wrapped = secretStore.wrap(target.secretRef(),target.secretVersion(),properties.grantTtlSeconds());
        return new Grant(wrapped.token(),wrapped.ttlSeconds(),target.authType(),target.materialType(),target.materialVersion(),target.accessConfig());
    }

    @Transactional
    public void reportHealth(UUID leaseId, String eventType, String healthStatus, String authStatus, Integer cooldownSeconds,
                             String correlationId) {
        jdbc.sql("""
                INSERT INTO collector.access_health_event(profile_id,session_id,lease_id,event_type,health_status,
                    auth_status,cooldown_until,correlation_id)
                SELECT profile_id,session_id,id,:event,:health,:auth,
                    CASE WHEN :cooldown IS NULL THEN NULL ELSE now()+(:cooldown*interval '1 second') END,:correlation
                FROM collector.access_lease WHERE id=:lease
                """).param("event",eventType).param("health",healthStatus).param("auth",authStatus)
                .param("cooldown",cooldownSeconds).param("correlation",correlationId).param("lease",leaseId).update();
        if (healthStatus != null || cooldownSeconds != null) {
            jdbc.sql("""
                    UPDATE collector.access_profile p SET
                      health_status=COALESCE(:health,p.health_status),
                      cooldown_until=CASE WHEN :cooldown IS NULL THEN p.cooldown_until ELSE now()+(:cooldown*interval '1 second') END,
                      updated_at=now(),version=version+1
                    FROM collector.access_lease l WHERE l.id=:lease AND p.id=l.profile_id
                    """).param("health",healthStatus).param("cooldown",cooldownSeconds).param("lease",leaseId).update();
        }
        if (authStatus != null) {
            jdbc.sql("""
                    UPDATE collector.access_session s SET auth_status=:auth,
                      health_status=COALESCE(:health,s.health_status)
                    FROM collector.access_lease l WHERE l.id=:lease AND s.id=l.session_id
                    """).param("auth",authStatus).param("health",healthStatus).param("lease",leaseId).update();
        }
    }

    private record GrantTarget(long leaseVersion,String secretRef,int secretVersion,String authType,String materialType,int materialVersion,String accessConfig) {}
    public record Grant(String wrappedToken,int ttlSeconds,String authType,String materialType,int materialVersion,String accessConfig) {}
}
