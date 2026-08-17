package vn.ebs.collector.orchestrator.sourceaccess.domain;

/** Closed vocabularies shared by the Source Access bounded module. */
public final class AccessTypes {
    private AccessTypes() {}

    public enum Provider { FACEBOOK, HTTP_API }
    public enum AuthType { PUBLIC, API_KEY, BROWSER_SESSION, OAUTH2 }
    public enum CredentialType { API_KEY, BEARER_TOKEN, OAUTH2, CLIENT_CERTIFICATE }
    public enum LifecycleStatus { ACTIVE, DISABLED }
    public enum HealthStatus { HEALTHY, DEGRADED, UNHEALTHY }
    public enum AuthStatus { AUTHENTICATED, AUTH_REQUIRED, MFA_REQUIRED, CHECKPOINT, EXPIRED }
    public enum ArtifactType { PLAYWRIGHT_STORAGE_STATE, BROWSER_PROFILE, COOKIE_JAR, OAUTH_TOKEN_SET }
    public enum LeaseStatus { PENDING, ACTIVE, RELEASED, EXPIRED, REVOKED }
    public enum AuthenticationReason { INITIAL_LOGIN, SESSION_EXPIRED, MFA_REQUIRED, CHECKPOINT, MANUAL_REAUTH, IDENTITY_MISMATCH }
    public enum AuthenticationTaskStatus { PENDING, CLAIMED, WAITING_FOR_LOGIN, VALIDATING, COMPLETED, FAILED, CANCELLED }
}
