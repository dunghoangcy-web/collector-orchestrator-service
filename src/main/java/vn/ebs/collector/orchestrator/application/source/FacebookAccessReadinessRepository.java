package vn.ebs.collector.orchestrator.application.source;

import java.time.Instant;

public interface FacebookAccessReadinessRepository {
    Availability availability(Instant now);

    record Availability(int eligibleProfiles, int authenticatedSessions, int profilesWithCapacity) {}
}
