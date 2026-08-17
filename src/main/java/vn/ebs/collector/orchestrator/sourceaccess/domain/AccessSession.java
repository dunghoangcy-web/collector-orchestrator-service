package vn.ebs.collector.orchestrator.sourceaccess.domain;

import java.time.Instant;
import java.util.UUID;

import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;

public record AccessSession(
        UUID id, UUID profileId, int sessionVersion, ArtifactType artifactType,
        int artifactVersion, String contentType, String secretRef, AuthStatus authStatus,
        HealthStatus healthStatus, Instant validatedAt, Instant expiresAt,
        boolean current, UUID replacedById, Instant createdAt) {

    public boolean usable(Instant now) {
        return current && authStatus == AuthStatus.AUTHENTICATED
                && healthStatus != HealthStatus.UNHEALTHY
                && (expiresAt == null || expiresAt.isAfter(now));
    }
}
