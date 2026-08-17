package vn.ebs.collector.orchestrator.sourceaccess.application;

import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessLease;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AllocationRejection;

import java.util.List;

public record AllocationOutcome(AccessLease lease, List<AllocationRejection> rejections) {
    public boolean allocated() { return lease != null; }
}
