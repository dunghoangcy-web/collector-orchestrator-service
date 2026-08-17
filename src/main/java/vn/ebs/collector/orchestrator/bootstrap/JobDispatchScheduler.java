package vn.ebs.collector.orchestrator.bootstrap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import vn.ebs.collector.orchestrator.application.job.JobDispatchService;

@Component
@Profile("worker")
public class JobDispatchScheduler {

    private static final Logger log = LoggerFactory.getLogger(JobDispatchScheduler.class);

    private final JobDispatchService jobDispatchService;

    public JobDispatchScheduler(JobDispatchService jobDispatchService) {
        this.jobDispatchService = jobDispatchService;
    }

    @Scheduled(fixedDelayString = "${ebs.collector.dispatch-poll-delay-ms}")
    public void tick() {
        int dispatched = jobDispatchService.dispatchOnce();
        if (dispatched > 0) {
            log.debug("Đã dispatch {} job", dispatched);
        }
    }
}
