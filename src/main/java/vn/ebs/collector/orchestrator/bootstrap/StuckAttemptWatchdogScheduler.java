package vn.ebs.collector.orchestrator.bootstrap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.application.job.JobDispatchService;
import vn.ebs.collector.orchestrator.application.job.StuckAttemptProcessor;
import vn.ebs.collector.orchestrator.config.OrchestratorProperties;

@Component
@Profile("worker")
public class StuckAttemptWatchdogScheduler {

    private static final Logger log = LoggerFactory.getLogger(StuckAttemptWatchdogScheduler.class);

    private final StuckAttemptProcessor stuckAttemptProcessor;
    private final JobDispatchService jobDispatchService;
    private final OrchestratorProperties properties;

    public StuckAttemptWatchdogScheduler(StuckAttemptProcessor stuckAttemptProcessor,
                                          JobDispatchService jobDispatchService,
                                          OrchestratorProperties properties) {
        this.stuckAttemptProcessor = stuckAttemptProcessor;
        this.jobDispatchService = jobDispatchService;
        this.properties = properties;
    }

    /** Drains every currently-stuck attempt per tick, bounded by dispatchBatchSize as a safety cap
     *  against pathological cases (should never actually be hit in practice). */
    @Scheduled(fixedDelayString = "${ebs.collector.watchdog-poll-delay-ms}")
    public void tick() {
        int processed = 0;
        while (processed < properties.dispatchBatchSize() && stuckAttemptProcessor.processOne()) {
            processed++;
        }
        if (processed > 0) {
            log.debug("Watchdog đã xử lý {} attempt bị treo", processed);
        }
    }

    /** Much rarer than the stuck-attempt drain above — orphaned dispatches only arise from a crash
     *  between claiming a job and inserting its attempt row. */
    @Scheduled(fixedDelayString = "${ebs.collector.orphan-sweep-poll-delay-ms}")
    public void sweepTick() {
        jobDispatchService.sweepOrphanedDispatches();
    }
}
