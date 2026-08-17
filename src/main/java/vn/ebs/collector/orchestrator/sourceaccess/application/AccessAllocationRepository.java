package vn.ebs.collector.orchestrator.sourceaccess.application;

import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessLease;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface AccessAllocationRepository {
    Optional<AccessLease> findByExecutionId(UUID executionId);
    List<AllocationCandidate> lockCandidates(AllocationRequest request, Instant now);
    Optional<AccessLease> tryInsertLease(AllocationRequest request, AllocationCandidate candidate, Instant now);
    Optional<AccessLease> findLease(UUID leaseId);
    boolean activate(UUID leaseId, String holder, long version, Instant now);
    boolean heartbeat(UUID executionId, String holder, Instant now, Instant expiresAt);
    boolean release(UUID leaseId, String holder, String reason, Instant now);
    int expireDue(Instant now);
}
