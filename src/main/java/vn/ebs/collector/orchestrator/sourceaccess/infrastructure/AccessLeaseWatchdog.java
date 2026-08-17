package vn.ebs.collector.orchestrator.sourceaccess.infrastructure;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.sourceaccess.application.AccessAllocationService;

@Component
public class AccessLeaseWatchdog {
    private static final Logger log=LoggerFactory.getLogger(AccessLeaseWatchdog.class);
    private final AccessAllocationService service;
    public AccessLeaseWatchdog(AccessAllocationService service) { this.service=service; }

    @Scheduled(fixedDelayString="${ebs.source-access.watchdog-delay-ms:5000}")
    public void expireLeases() {
        int expired=service.expireDue();
        if (expired>0) log.info("Expired {} Source Access leases",expired);
    }
}
