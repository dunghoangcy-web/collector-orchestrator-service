package vn.ebs.collector.orchestrator.sourceaccess.application;

import vn.ebs.collector.orchestrator.sourceaccess.domain.AllocationRejection;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static vn.ebs.collector.orchestrator.sourceaccess.domain.AllocationRejection.Code.*;

public final class StandardEligibilityPolicies {
    private StandardEligibilityPolicies() {}

    public static List<EligibilityPolicy> all() {
        return List.of(
                StandardEligibilityPolicies::provider,
                StandardEligibilityPolicies::authType,
                StandardEligibilityPolicies::lifecycle,
                StandardEligibilityPolicies::authentication,
                StandardEligibilityPolicies::health,
                StandardEligibilityPolicies::cooldown,
                StandardEligibilityPolicies::capacity);
    }

    private static Optional<AllocationRejection> provider(AllocationRequest r, AllocationCandidate c, Instant now) {
        return c.profile().provider() == r.provider() ? Optional.empty() : reject(PROVIDER_MISMATCH);
    }
    private static Optional<AllocationRejection> authType(AllocationRequest r, AllocationCandidate c, Instant now) {
        return c.profile().authType() == r.authType() ? Optional.empty() : reject(AUTH_TYPE_MISMATCH);
    }
    private static Optional<AllocationRejection> lifecycle(AllocationRequest r, AllocationCandidate c, Instant now) {
        return c.profile().lifecycleStatus() == LifecycleStatus.ACTIVE ? Optional.empty() : reject(PROFILE_DISABLED);
    }
    private static Optional<AllocationRejection> authentication(AllocationRequest r, AllocationCandidate c, Instant now) {
        if (r.authType() != AuthType.BROWSER_SESSION) return Optional.empty();
        if (c.currentSession() == null) return reject(AUTH_REQUIRED);
        if (c.currentSession().authStatus() != AuthStatus.AUTHENTICATED) return reject(AUTH_REQUIRED);
        return c.currentSession().usable(now) ? Optional.empty() : reject(SESSION_EXPIRED);
    }
    private static Optional<AllocationRejection> health(AllocationRequest r, AllocationCandidate c, Instant now) {
        return c.profile().healthStatus() != HealthStatus.UNHEALTHY ? Optional.empty() : reject(HEALTH_BELOW_THRESHOLD);
    }
    private static Optional<AllocationRejection> cooldown(AllocationRequest r, AllocationCandidate c, Instant now) {
        return c.profile().coolingDown(now) ? reject(COOLDOWN_ACTIVE) : Optional.empty();
    }
    private static Optional<AllocationRejection> capacity(AllocationRequest r, AllocationCandidate c, Instant now) {
        if (c.activeProfileLeases() >= c.profile().maxConcurrency()) return reject(CAPACITY_EXHAUSTED);
        if (r.authType() == AuthType.BROWSER_SESSION && c.activeSessionLeases() >= 1) return reject(CAPACITY_EXHAUSTED);
        return Optional.empty();
    }
    private static Optional<AllocationRejection> reject(AllocationRejection.Code code) {
        return Optional.of(new AllocationRejection(code, code.name()));
    }
}
