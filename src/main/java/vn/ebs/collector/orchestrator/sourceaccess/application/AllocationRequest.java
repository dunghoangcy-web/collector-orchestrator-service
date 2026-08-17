package vn.ebs.collector.orchestrator.sourceaccess.application;

import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.AuthType;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.Provider;

import java.time.Duration;
import java.util.UUID;

public record AllocationRequest(
        UUID sourceId, UUID jobId, UUID executionId, String holder,
        Provider provider, AuthType authType, UUID pinnedProfileId, Duration leaseTtl) {
    public AllocationRequest {
        if (leaseTtl == null || leaseTtl.isNegative() || leaseTtl.isZero()) {
            throw new IllegalArgumentException("leaseTtl phải dương");
        }
    }
}
