package vn.ebs.collector.orchestrator.sourceaccess.application;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessLease;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AllocationRejection;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class AccessAllocationService {
    private final AccessAllocationRepository repository;
    private final List<EligibilityPolicy> policies;
    private final Clock clock;

    @Autowired
    public AccessAllocationService(AccessAllocationRepository repository) {
        this(repository, StandardEligibilityPolicies.all(), Clock.systemUTC());
    }

    AccessAllocationService(AccessAllocationRepository repository, List<EligibilityPolicy> policies, Clock clock) {
        this.repository = repository;
        this.policies = List.copyOf(policies);
        this.clock = clock;
    }

    @Transactional
    public AllocationOutcome allocate(AllocationRequest request) {
        Optional<AccessLease> existing = repository.findByExecutionId(request.executionId());
        if (existing.isPresent()) return new AllocationOutcome(existing.get(), List.of());

        Instant now = clock.instant();
        List<AllocationRejection> rejected = new ArrayList<>();
        List<AllocationCandidate> candidates = repository.lockCandidates(request, now).stream()
                .sorted(candidateComparator(request))
                .toList();

        for (AllocationCandidate candidate : candidates) {
            Optional<AllocationRejection> rejection = firstRejection(request, candidate, now);
            if (rejection.isPresent()) {
                rejected.add(rejection.get());
                continue;
            }
            Optional<AccessLease> lease = repository.tryInsertLease(request, candidate, now);
            if (lease.isPresent()) return new AllocationOutcome(lease.get(), rejected);
            rejected.add(new AllocationRejection(AllocationRejection.Code.CAPACITY_EXHAUSTED,
                    "capacity thay đổi trong lúc allocation"));
        }
        return new AllocationOutcome(null, List.copyOf(rejected));
    }

    @Transactional
    public boolean activate(UUID leaseId, String holder, long version) {
        return repository.activate(leaseId, holder, version, clock.instant());
    }

    @Transactional
    public boolean heartbeat(UUID executionId, String holder, Duration ttl) {
        Instant now = clock.instant();
        return repository.heartbeat(executionId, holder, now, now.plus(ttl));
    }

    @Transactional
    public boolean release(UUID leaseId, String holder, String reason) {
        return repository.release(leaseId, holder, reason, clock.instant());
    }

    @Transactional
    public int expireDue() {
        return repository.expireDue(clock.instant());
    }

    private Optional<AllocationRejection> firstRejection(
            AllocationRequest request, AllocationCandidate candidate, Instant now) {
        for (EligibilityPolicy policy : policies) {
            Optional<AllocationRejection> rejection = policy.evaluate(request, candidate, now);
            if (rejection.isPresent()) return rejection;
        }
        return Optional.empty();
    }

    private Comparator<AllocationCandidate> candidateComparator(AllocationRequest request) {
        return Comparator
                .comparing((AllocationCandidate c) -> request.pinnedProfileId() != null
                        && request.pinnedProfileId().equals(c.profile().id()) ? 0 : 1)
                .thenComparingInt(AllocationCandidate::bindingPriority)
                .thenComparing(c -> c.profile().lastAllocatedAt(), Comparator.nullsFirst(Comparator.naturalOrder()))
                .thenComparing(c -> c.profile().id());
    }
}
