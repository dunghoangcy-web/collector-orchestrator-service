package vn.ebs.collector.orchestrator.sourceaccess.domain;

import java.time.Instant;
import java.util.UUID;

import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.LeaseStatus;

public record AccessLease(
        UUID id, UUID profileId, UUID sessionId, UUID credentialId, UUID sourceId,
        UUID jobId, UUID executionId, String holder, LeaseStatus status,
        Instant issuedAt, Instant activatedAt, Instant expiresAt,
        Instant lastHeartbeatAt, Instant releasedAt, String releaseReason, long version) {

    public boolean consumesCapacity(Instant now) {
        return (status == LeaseStatus.PENDING || status == LeaseStatus.ACTIVE) && expiresAt.isAfter(now);
    }
}
