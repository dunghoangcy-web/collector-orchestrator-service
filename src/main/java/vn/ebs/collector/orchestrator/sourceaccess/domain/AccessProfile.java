package vn.ebs.collector.orchestrator.sourceaccess.domain;

import java.time.Instant;
import java.util.UUID;

import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;

public record AccessProfile(
        UUID id, UUID accountId, String name, Provider provider, AuthType authType,
        UUID credentialId, LifecycleStatus lifecycleStatus, HealthStatus healthStatus,
        Instant cooldownUntil, int maxConcurrency, String quotaPolicy,
        Instant lastAllocatedAt, long version, Instant createdAt, Instant updatedAt) {

    public AccessProfile {
        if (maxConcurrency < 1) throw new IllegalArgumentException("maxConcurrency phải >= 1");
        boolean needsCredential = authType == AuthType.API_KEY || authType == AuthType.OAUTH2;
        if (needsCredential != (credentialId != null)) {
            throw new IllegalArgumentException("credential không khớp authType");
        }
    }

    public boolean coolingDown(Instant now) {
        return cooldownUntil != null && cooldownUntil.isAfter(now);
    }

    public boolean draining(int activeLeases) {
        return activeLeases > maxConcurrency;
    }

    public int availableSlots(int activeLeases) {
        return Math.max(0, maxConcurrency - activeLeases);
    }
}
