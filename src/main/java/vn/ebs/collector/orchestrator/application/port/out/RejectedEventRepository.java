package vn.ebs.collector.orchestrator.application.port.out;

import vn.ebs.collector.orchestrator.domain.job.RejectedEvent;

public interface RejectedEventRepository {

    void insert(RejectedEvent event);
}
