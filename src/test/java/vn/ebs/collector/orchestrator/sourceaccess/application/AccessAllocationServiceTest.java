package vn.ebs.collector.orchestrator.sourceaccess.application;

import org.junit.jupiter.api.Test;
import vn.ebs.collector.orchestrator.sourceaccess.domain.*;

import java.time.*;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;
import static vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;

class AccessAllocationServiceTest {
    private static final Instant NOW=Instant.parse("2026-08-14T00:00:00Z");

    @Test void choosesEligibleLeastRecentlyUsedCandidate() {
        FakeRepository repository=new FakeRepository();
        repository.candidates=List.of(candidate(profile("a",NOW.minusSeconds(10),2),0),candidate(profile("b",null,2),0));
        AccessAllocationService service=new AccessAllocationService(repository,StandardEligibilityPolicies.all(),Clock.fixed(NOW,ZoneOffset.UTC));
        AllocationOutcome outcome=service.allocate(request());
        assertThat(outcome.allocated()).isTrue();
        assertThat(outcome.lease().profileId()).isEqualTo(repository.candidates.get(1).profile().id());
    }

    @Test void capacityAndCooldownAreIndependentDimensions() {
        FakeRepository repository=new FakeRepository();
        AccessProfile cooling=new AccessProfile(UUID.randomUUID(),UUID.randomUUID(),"cooling",Provider.HTTP_API,AuthType.API_KEY,
                UUID.randomUUID(),LifecycleStatus.ACTIVE,HealthStatus.HEALTHY,NOW.plusSeconds(60),4,"{}",null,0,NOW,NOW);
        repository.candidates=List.of(candidate(cooling,1));
        AccessAllocationService service=new AccessAllocationService(repository,StandardEligibilityPolicies.all(),Clock.fixed(NOW,ZoneOffset.UTC));
        AllocationOutcome outcome=service.allocate(request());
        assertThat(outcome.allocated()).isFalse();
        assertThat(outcome.rejections()).extracting(AllocationRejection::code)
                .containsExactly(AllocationRejection.Code.COOLDOWN_ACTIVE);
    }

    @Test void allocationIsIdempotentByExecution() {
        FakeRepository repository=new FakeRepository();
        AccessLease existing=lease(UUID.randomUUID()); repository.existing=existing;
        AccessAllocationService service=new AccessAllocationService(repository,StandardEligibilityPolicies.all(),Clock.fixed(NOW,ZoneOffset.UTC));
        assertThat(service.allocate(request()).lease()).isSameAs(existing);
        assertThat(repository.lockCalls).isZero();
    }

    private static AllocationRequest request() {
        return new AllocationRequest(UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID(),"worker-1",
                Provider.HTTP_API,AuthType.API_KEY,null,Duration.ofMinutes(2));
    }
    private static AccessProfile profile(String name,Instant last,int capacity) {
        return new AccessProfile(UUID.randomUUID(),UUID.randomUUID(),name,Provider.HTTP_API,AuthType.API_KEY,
                UUID.randomUUID(),LifecycleStatus.ACTIVE,HealthStatus.HEALTHY,null,capacity,"{}",last,0,NOW,NOW);
    }
    private static AllocationCandidate candidate(AccessProfile p,int active) { return new AllocationCandidate(p,null,100,active,0); }
    private static AccessLease lease(UUID profile) { return new AccessLease(UUID.randomUUID(),profile,null,UUID.randomUUID(),
            UUID.randomUUID(),UUID.randomUUID(),UUID.randomUUID(),"worker-1",LeaseStatus.PENDING,NOW,null,NOW.plusSeconds(120),null,null,null,0); }

    static class FakeRepository implements AccessAllocationRepository {
        List<AllocationCandidate> candidates=List.of(); AccessLease existing; int lockCalls;
        public Optional<AccessLease> findByExecutionId(UUID id){return Optional.ofNullable(existing);}
        public List<AllocationCandidate> lockCandidates(AllocationRequest r,Instant n){lockCalls++;return candidates;}
        public Optional<AccessLease> tryInsertLease(AllocationRequest r,AllocationCandidate c,Instant n){return Optional.of(lease(c.profile().id()));}
        public Optional<AccessLease> findLease(UUID id){return Optional.empty();}
        public boolean activate(UUID id,String h,long v,Instant n){return true;}
        public boolean heartbeat(UUID id,String h,Instant n,Instant e){return true;}
        public boolean release(UUID id,String h,String reason,Instant n){return true;}
        public int expireDue(Instant n){return 0;}
    }
}
