package vn.ebs.collector.orchestrator.sourceaccess.application;

import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessProfile;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessSession;

public record AllocationCandidate(
        AccessProfile profile, AccessSession currentSession, int bindingPriority,
        int activeProfileLeases, int activeSessionLeases) {}
