package vn.ebs.collector.orchestrator.application.port.out;

import java.util.UUID;

public interface ConsumedEventRepository {

    /** Returns true the first time this event_id is seen for the topic, false on replay (dedupe). */
    boolean recordIfNew(UUID eventId, String topic);
}
