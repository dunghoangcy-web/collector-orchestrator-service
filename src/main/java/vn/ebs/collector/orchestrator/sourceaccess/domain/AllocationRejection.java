package vn.ebs.collector.orchestrator.sourceaccess.domain;

public record AllocationRejection(Code code, String details) {
    public enum Code {
        PROVIDER_MISMATCH, AUTH_TYPE_MISMATCH, SOURCE_NOT_ALLOWED, PROFILE_DISABLED,
        AUTH_REQUIRED, SESSION_EXPIRED, HEALTH_BELOW_THRESHOLD, COOLDOWN_ACTIVE,
        QUOTA_EXHAUSTED, CAPACITY_EXHAUSTED
    }
}
