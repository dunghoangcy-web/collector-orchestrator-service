package vn.ebs.collector.orchestrator.sourceaccess.application;

import vn.ebs.collector.orchestrator.sourceaccess.domain.AllocationRejection;

import java.time.Instant;
import java.util.Optional;

@FunctionalInterface
public interface EligibilityPolicy {
    Optional<AllocationRejection> evaluate(AllocationRequest request, AllocationCandidate candidate, Instant now);
}
