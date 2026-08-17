package vn.ebs.collector.orchestrator.sourceaccess.application;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import vn.ebs.collector.orchestrator.sourceaccess.config.SourceAccessProperties;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class SourceAccessAdminService {
    private static final int MAX_ARTIFACT_BYTES = 2 * 1024 * 1024;
    private final JdbcClient jdbc;
    private final SecretStore secrets;
    private final SourceAccessProperties properties;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactions;
    private final SecureRandom random = new SecureRandom();

    public SourceAccessAdminService(JdbcClient jdbc, SecretStore secrets, SourceAccessProperties properties,
                                    ObjectMapper objectMapper, TransactionTemplate transactions) {
        this.jdbc = jdbc; this.secrets = secrets; this.properties = properties; this.objectMapper=objectMapper;
        this.transactions=transactions;
    }

    @Transactional
    public AccountView createAccount(Provider provider, String displayName, String maskedIdentity,
                                     String owner, Map<String,Object> metadata) {
        return jdbc.sql("""
                INSERT INTO collector.access_account(provider,external_identity_masked,display_name,owner_name,metadata)
                VALUES (:provider,:identity,:name,:owner,CAST(:metadata AS jsonb)) RETURNING id,provider,external_identity_masked,
                    display_name,owner_name,enabled,metadata::text,created_at,updated_at
                """).param("provider", provider.name()).param("identity", maskedIdentity)
                .param("name", displayName).param("owner", owner)
                .param("metadata", toJson(metadata))
                .query((rs,n) -> new AccountView(rs.getObject("id",UUID.class), Provider.valueOf(rs.getString("provider")),
                        rs.getString("external_identity_masked"),rs.getString("display_name"),rs.getString("owner_name"),
                        rs.getBoolean("enabled"),rs.getString("metadata"),rs.getTimestamp("created_at").toInstant(),
                        rs.getTimestamp("updated_at").toInstant())).single();
    }

    public List<AccountView> listAccounts() {
        return jdbc.sql("""
                SELECT id,provider,external_identity_masked,display_name,owner_name,enabled,
                    metadata::text,created_at,updated_at FROM collector.access_account ORDER BY display_name
                """).query((rs,n) -> new AccountView(rs.getObject("id",UUID.class), Provider.valueOf(rs.getString("provider")),
                rs.getString("external_identity_masked"),rs.getString("display_name"),rs.getString("owner_name"),
                rs.getBoolean("enabled"),rs.getString("metadata"),rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant())).list();
    }

    public CredentialView createApiKey(UUID accountId, byte[] material, Instant expiresAt) {
        if (material == null || material.length == 0) throw new IllegalArgumentException("API key không được rỗng");
        UUID id = UUID.randomUUID();
        String path = "source-access/credentials/" + id;
        SecretStore.SecretVersion stored = secrets.write(path, material);
        String fingerprint = sha256(material);
        java.util.Arrays.fill(material, (byte) 0);
        try {
            return jdbc.sql("""
                    INSERT INTO collector.access_credential(id,account_id,credential_type,secret_ref,secret_version,fingerprint,expires_at)
                    VALUES (:id,:account,'API_KEY',:ref,:version,:fingerprint,:expires)
                    RETURNING id,account_id,credential_type,secret_version,fingerprint,expires_at,revoked_at,created_at
                    """).param("id",id).param("account",accountId).param("ref",stored.reference())
                    .param("version",stored.version()).param("fingerprint",fingerprint).param("expires",timestamp(expiresAt))
                    .query((rs,n) -> credentialView(rs)).single();
        } catch (RuntimeException failure) {
            secrets.revoke(stored.reference(), stored.version());
            throw failure;
        }
    }

    @Transactional
    public ProfileView createProfile(UUID accountId, String name, Provider provider, AuthType authType,
                                     UUID credentialId, int maxConcurrency, Map<String,Object> accessConfig) {
        return jdbc.sql("""
                INSERT INTO collector.access_profile(account_id,name,provider,auth_type,credential_id,max_concurrency,access_config)
                VALUES (:account,:name,:provider,:auth,:credential,:capacity,CAST(:accessConfig AS jsonb)) RETURNING *
                """).param("account",accountId).param("name",name).param("provider",provider.name())
                .param("auth",authType.name()).param("credential",credentialId).param("capacity",maxConcurrency)
                .param("accessConfig",toJson(accessConfig))
                .query((rs,n) -> profileView(rs,0)).single();
    }

    public List<ProfileView> listProfiles() {
        return jdbc.sql("""
                SELECT p.*,(SELECT count(*) FROM collector.access_lease l WHERE l.profile_id=p.id
                    AND l.status IN ('PENDING','ACTIVE') AND l.expires_at>now()) active_leases
                FROM collector.access_profile p ORDER BY p.name
                """).query((rs,n) -> profileView(rs,rs.getInt("active_leases"))).list();
    }

    @Transactional
    public ProfileView updateProfile(UUID profileId, LifecycleStatus lifecycle, HealthStatus health,
                                     Integer maxConcurrency, Instant cooldownUntil) {
        return jdbc.sql("""
                UPDATE collector.access_profile SET
                    lifecycle_status=COALESCE(:lifecycle,lifecycle_status),
                    health_status=COALESCE(:health,health_status),
                    max_concurrency=COALESCE(:capacity,max_concurrency),
                    cooldown_until=:cooldown,version=version+1,updated_at=now()
                WHERE id=:id RETURNING *
                """).param("lifecycle",lifecycle==null?null:lifecycle.name())
                .param("health",health==null?null:health.name()).param("capacity",maxConcurrency)
                .param("cooldown",timestamp(cooldownUntil)).param("id",profileId)
                .query((rs,n)->profileView(rs,activeLeaseCount(profileId))).single();
    }

    public List<SessionView> listSessions(UUID profileId) {
        return jdbc.sql("""
                SELECT id,profile_id,session_version,artifact_type,artifact_version,auth_status,
                    health_status,validated_at,is_current FROM collector.access_session
                WHERE (:profile::uuid IS NULL OR profile_id=:profile::uuid)
                ORDER BY created_at DESC
                """).param("profile",profileId).query((rs,n)->sessionView(rs)).list();
    }

    public List<LeaseView> listLeases(boolean activeOnly) {
        return jdbc.sql("""
                SELECT id,profile_id,session_id,credential_id,source_id,job_id,execution_id,holder,status,
                    issued_at,expires_at,last_heartbeat_at,released_at,release_reason
                FROM collector.access_lease
                WHERE (:active=false OR (status IN ('PENDING','ACTIVE') AND expires_at>now()))
                ORDER BY issued_at DESC LIMIT 500
                """).param("active",activeOnly).query((rs,n)->new LeaseView(
                rs.getObject("id",UUID.class),rs.getObject("profile_id",UUID.class),rs.getObject("session_id",UUID.class),
                rs.getObject("credential_id",UUID.class),rs.getObject("source_id",UUID.class),rs.getObject("job_id",UUID.class),
                rs.getObject("execution_id",UUID.class),rs.getString("holder"),rs.getString("status"),
                rs.getTimestamp("issued_at").toInstant(),rs.getTimestamp("expires_at").toInstant(),
                instant(rs.getTimestamp("last_heartbeat_at")),instant(rs.getTimestamp("released_at")),rs.getString("release_reason"))).list();
    }

    public List<TaskView> listAuthenticationTasks() {
        return jdbc.sql("""
                SELECT id,profile_id,reason,status,claimed_by,created_by,correlation_id,created_at,completed_at,failure_code
                FROM collector.authentication_task ORDER BY created_at DESC LIMIT 500
                """).query((rs,n)->new TaskView(rs.getObject("id",UUID.class),rs.getObject("profile_id",UUID.class),
                rs.getString("reason"),rs.getString("status"),rs.getString("claimed_by"),rs.getString("created_by"),
                rs.getString("correlation_id"),rs.getTimestamp("created_at").toInstant(),
                instant(rs.getTimestamp("completed_at")),rs.getString("failure_code"))).list();
    }

    @Transactional
    public void failAuthenticationTask(UUID taskId, String failureCode) {
        int changed=jdbc.sql("""
                UPDATE collector.authentication_task SET status='FAILED',failure_code=:code,completed_at=now(),
                    upload_token_used_at=COALESCE(upload_token_used_at,now())
                WHERE id=:id AND status NOT IN ('COMPLETED','FAILED','CANCELLED')
                """).param("code",failureCode).param("id",taskId).update();
        if(changed!=1) throw new IllegalArgumentException("Authentication task không thể fail");
    }

    public List<HealthEventView> listHealthEvents(UUID profileId) {
        return jdbc.sql("""
                SELECT id,profile_id,session_id,lease_id,event_type,health_status,auth_status,cooldown_until,
                    correlation_id,created_at FROM collector.access_health_event
                WHERE (:profile::uuid IS NULL OR profile_id=:profile::uuid)
                ORDER BY created_at DESC LIMIT 500
                """).param("profile",profileId).query((rs,n)->new HealthEventView(rs.getObject("id",UUID.class),
                rs.getObject("profile_id",UUID.class),rs.getObject("session_id",UUID.class),rs.getObject("lease_id",UUID.class),
                rs.getString("event_type"),rs.getString("health_status"),rs.getString("auth_status"),
                instant(rs.getTimestamp("cooldown_until")),rs.getString("correlation_id"),rs.getTimestamp("created_at").toInstant())).list();
    }

    @Transactional
    public void bindSource(UUID sourceId, UUID profileId, int priority) {
        jdbc.sql("""
                INSERT INTO collector.source_access_binding(source_id,profile_id,priority,enabled)
                VALUES (:source,:profile,:priority,true)
                ON CONFLICT(source_id,profile_id) DO UPDATE SET priority=excluded.priority,enabled=true
                """).param("source",sourceId).param("profile",profileId).param("priority",priority).update();
    }

    @Transactional
    public AuthenticationTaskView createAuthenticationTask(UUID profileId, AuthenticationReason reason,
                                                           String actor, String correlationId) {
        byte[] tokenBytes = new byte[32]; random.nextBytes(tokenBytes);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(tokenBytes);
        String hash = sha256(token.getBytes(StandardCharsets.UTF_8));
        Instant expires = Instant.now().plusSeconds(properties.uploadTokenTtlSeconds());
        AuthenticationTaskView task = jdbc.sql("""
                INSERT INTO collector.authentication_task(profile_id,reason,status,upload_token_hash,
                    upload_token_expires_at,created_by,correlation_id)
                VALUES (:profile,:reason,'PENDING',:hash,:expires,:actor,:correlation)
                RETURNING id,profile_id,reason,status,created_at,upload_token_expires_at
                """).param("profile",profileId).param("reason",reason.name()).param("hash",hash)
                .param("expires",timestamp(expires)).param("actor",actor).param("correlation",correlationId)
                .query((rs,n) -> new AuthenticationTaskView(rs.getObject("id",UUID.class),rs.getObject("profile_id",UUID.class),
                        AuthenticationReason.valueOf(rs.getString("reason")),AuthenticationTaskStatus.valueOf(rs.getString("status")),
                        rs.getTimestamp("created_at").toInstant(),rs.getTimestamp("upload_token_expires_at").toInstant(),null)).single();
        return new AuthenticationTaskView(task.id(),task.profileId(),task.reason(),task.status(),task.createdAt(),task.tokenExpiresAt(),token);
    }

    @Transactional
    public void claimAuthenticationTask(UUID taskId, String token, String helperId) {
        int changed = jdbc.sql("""
                UPDATE collector.authentication_task SET status='WAITING_FOR_LOGIN',claimed_by=:helper,
                    claim_expires_at=upload_token_expires_at
                WHERE id=:id AND status='PENDING' AND upload_token_hash=:hash
                    AND upload_token_expires_at>now() AND upload_token_used_at IS NULL
                """).param("helper",helperId).param("id",taskId)
                .param("hash",sha256(token.getBytes(StandardCharsets.UTF_8))).update();
        if (changed != 1) throw new IllegalArgumentException("Authentication task/token không hợp lệ");
    }

    public SessionView uploadSessionArtifact(UUID taskId, String token, ArtifactType artifactType,
                                             int artifactVersion, String contentType, byte[] artifact) {
        if (artifact.length == 0 || artifact.length > MAX_ARTIFACT_BYTES) throw new IllegalArgumentException("Artifact vượt giới hạn");
        validateArtifactEnvelope(artifactType, artifactVersion, contentType, artifact);
        TaskUploadTarget target = jdbc.sql("""
                SELECT t.profile_id,COALESCE(max(s.session_version),0)+1 next_version
                FROM collector.authentication_task t LEFT JOIN collector.access_session s ON s.profile_id=t.profile_id
                WHERE t.id=:id AND t.status='WAITING_FOR_LOGIN' AND t.upload_token_hash=:hash
                  AND t.upload_token_expires_at>now() AND t.upload_token_used_at IS NULL
                GROUP BY t.profile_id
                """).param("id",taskId).param("hash",sha256(token.getBytes(StandardCharsets.UTF_8)))
                .query((rs,n) -> new TaskUploadTarget(rs.getObject("profile_id",UUID.class),rs.getInt("next_version")))
                .optional().orElseThrow(() -> new IllegalArgumentException("Upload token không hợp lệ hoặc đã dùng"));
        UUID sessionId = UUID.randomUUID();
        SecretStore.SecretVersion stored = secrets.write("source-access/sessions/" + sessionId, artifact);
        java.util.Arrays.fill(artifact,(byte)0);
        try {
            return transactions.execute(status -> persistSession(taskId,target,sessionId,artifactType,artifactVersion,contentType,stored));
        } catch (RuntimeException failure) {
            secrets.revoke(stored.reference(),stored.version()); throw failure;
        }
    }

    private void validateArtifactEnvelope(ArtifactType type, int version, String contentType, byte[] artifact) {
        if (type != ArtifactType.PLAYWRIGHT_STORAGE_STATE || version != 1) {
            throw new IllegalArgumentException("Artifact type/version chưa được hỗ trợ");
        }
        if (!"application/json".equalsIgnoreCase(contentType)) {
            throw new IllegalArgumentException("PLAYWRIGHT_STORAGE_STATE phải là application/json");
        }
        try {
            var root = objectMapper.readTree(artifact);
            if (!root.isObject() || !root.path("cookies").isArray() || !root.path("origins").isArray()) {
                throw new IllegalArgumentException("Playwright storage state không hợp lệ");
            }
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("Artifact JSON không hợp lệ", e);
        }
    }

    protected SessionView persistSession(UUID taskId, TaskUploadTarget target, UUID sessionId,
                                         ArtifactType type, int artifactVersion, String contentType,
                                         SecretStore.SecretVersion stored) {
        jdbc.sql("UPDATE collector.authentication_task SET status='VALIDATING',upload_token_used_at=now() WHERE id=:id")
                .param("id",taskId).update();
        jdbc.sql("UPDATE collector.access_session SET is_current=false WHERE profile_id=:profile AND is_current=true")
                .param("profile",target.profileId()).update();
        SessionView session = jdbc.sql("""
                INSERT INTO collector.access_session(id,profile_id,session_version,artifact_type,artifact_version,
                    content_type,secret_ref,secret_version,auth_status,health_status,validated_at,is_current)
                VALUES (:id,:profile,:version,:type,:artifactVersion,:contentType,:ref,:secretVersion,'AUTHENTICATED','HEALTHY',now(),true)
                RETURNING id,profile_id,session_version,artifact_type,artifact_version,auth_status,health_status,validated_at,is_current
                """).param("id",sessionId).param("profile",target.profileId()).param("version",target.version())
                .param("type",type.name()).param("artifactVersion",artifactVersion).param("contentType",contentType)
                .param("ref",stored.reference()).param("secretVersion",stored.version())
                .query((rs,n) -> sessionView(rs)).single();
        jdbc.sql("UPDATE collector.authentication_task SET status='COMPLETED',completed_at=now() WHERE id=:id AND status='VALIDATING'")
                .param("id",taskId).update();
        return session;
    }

    private static CredentialView credentialView(java.sql.ResultSet rs) throws java.sql.SQLException {
        var expires=rs.getTimestamp("expires_at"); var revoked=rs.getTimestamp("revoked_at");
        return new CredentialView(rs.getObject("id",UUID.class),rs.getObject("account_id",UUID.class),
                CredentialType.valueOf(rs.getString("credential_type")),rs.getInt("secret_version"),rs.getString("fingerprint"),
                expires==null?null:expires.toInstant(),revoked==null?null:revoked.toInstant(),rs.getTimestamp("created_at").toInstant());
    }
    private static ProfileView profileView(java.sql.ResultSet rs,int active) throws java.sql.SQLException {
        var cooldown=rs.getTimestamp("cooldown_until");
        int capacity=rs.getInt("max_concurrency");
        return new ProfileView(rs.getObject("id",UUID.class),rs.getObject("account_id",UUID.class),rs.getString("name"),
                Provider.valueOf(rs.getString("provider")),AuthType.valueOf(rs.getString("auth_type")),
                LifecycleStatus.valueOf(rs.getString("lifecycle_status")),HealthStatus.valueOf(rs.getString("health_status")),
                cooldown==null?null:cooldown.toInstant(),capacity,active,Math.max(0,capacity-active),active>capacity);
    }
    private static SessionView sessionView(java.sql.ResultSet rs) throws java.sql.SQLException {
        var validated=rs.getTimestamp("validated_at");
        return new SessionView(rs.getObject("id",UUID.class),rs.getObject("profile_id",UUID.class),rs.getInt("session_version"),
                ArtifactType.valueOf(rs.getString("artifact_type")),rs.getInt("artifact_version"),
                AuthStatus.valueOf(rs.getString("auth_status")),HealthStatus.valueOf(rs.getString("health_status")),
                validated==null?null:validated.toInstant(),rs.getBoolean("is_current"));
    }
    private static String sha256(byte[] value) { try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value)); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); } }
    private String toJson(Map<String,Object> value) {
        try { return objectMapper.writeValueAsString(value == null ? Map.of() : value); }
        catch (JsonProcessingException e) { throw new IllegalArgumentException("Metadata không serialize được",e); }
    }

    private record TaskUploadTarget(UUID profileId,int version) {}
    private int activeLeaseCount(UUID profileId) { return jdbc.sql("SELECT count(*) FROM collector.access_lease WHERE profile_id=:id AND status IN ('PENDING','ACTIVE') AND expires_at>now()")
            .param("id",profileId).query(Integer.class).single(); }
    private static Instant instant(java.sql.Timestamp value) { return value==null?null:value.toInstant(); }
    private static java.sql.Timestamp timestamp(Instant value) { return value==null?null:java.sql.Timestamp.from(value); }
    public record AccountView(UUID id,Provider provider,String externalIdentityMasked,String displayName,String owner,
                              boolean enabled,String metadata,Instant createdAt,Instant updatedAt) {}
    public record CredentialView(UUID id,UUID accountId,CredentialType credentialType,int secretVersion,String fingerprint,
                                 Instant expiresAt,Instant revokedAt,Instant createdAt) {}
    public record ProfileView(UUID id,UUID accountId,String name,Provider provider,AuthType authType,
                              LifecycleStatus lifecycleStatus,HealthStatus healthStatus,Instant cooldownUntil,
                              int maxConcurrency,int activeLeases,int availableSlots,boolean draining) {}
    public record SessionView(UUID id,UUID profileId,int sessionVersion,ArtifactType artifactType,int artifactVersion,
                              AuthStatus authStatus,HealthStatus healthStatus,Instant validatedAt,boolean current) {}
    public record AuthenticationTaskView(UUID id,UUID profileId,AuthenticationReason reason,AuthenticationTaskStatus status,
                                         Instant createdAt,Instant tokenExpiresAt,String oneTimeToken) {}
    public record LeaseView(UUID id,UUID profileId,UUID sessionId,UUID credentialId,UUID sourceId,UUID jobId,
                            UUID executionId,String holder,String status,Instant issuedAt,Instant expiresAt,
                            Instant lastHeartbeatAt,Instant releasedAt,String releaseReason) {}
    public record TaskView(UUID id,UUID profileId,String reason,String status,String claimedBy,String createdBy,
                           String correlationId,Instant createdAt,Instant completedAt,String failureCode) {}
    public record HealthEventView(UUID id,UUID profileId,UUID sessionId,UUID leaseId,String eventType,String healthStatus,
                                  String authStatus,Instant cooldownUntil,String correlationId,Instant createdAt) {}
}
