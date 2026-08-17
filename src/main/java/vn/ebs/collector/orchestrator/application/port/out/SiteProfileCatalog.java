package vn.ebs.collector.orchestrator.application.port.out;

import java.util.Optional;
import java.util.UUID;

/**
 * Reads the ACTIVE site profile for a NEWS source from crawler-service. Orchestrator does not
 * own site profiles (crawler-service does) but every NewsExecutionRequest requires a currently
 * ACTIVE one, so dispatch has a hard synchronous read dependency on crawler-service (finding #1).
 */
public interface SiteProfileCatalog {

    Optional<ActiveSiteProfile> findActiveProfile(UUID sourceId);

    record ActiveSiteProfile(UUID id, int version) {
    }
}
