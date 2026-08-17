package vn.ebs.collector.orchestrator.application.job;

import org.springframework.stereotype.Service;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobAttemptRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.JobAttempt;

import java.util.List;
import java.util.UUID;

@Service
public class JobQueryService {

    private final CrawlJobRepository crawlJobRepository;
    private final JobAttemptRepository jobAttemptRepository;

    public JobQueryService(CrawlJobRepository crawlJobRepository, JobAttemptRepository jobAttemptRepository) {
        this.crawlJobRepository = crawlJobRepository;
        this.jobAttemptRepository = jobAttemptRepository;
    }

    public CrawlJob getJob(UUID jobId) {
        return crawlJobRepository.findById(jobId)
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.JOB_NOT_FOUND,
                        "Không tìm thấy job " + jobId));
    }

    public List<JobAttempt> getAttempts(UUID jobId) {
        return jobAttemptRepository.findByJobId(jobId);
    }

    public List<CrawlJob> listBySource(UUID sourceId, int limit, int offset) {
        return crawlJobRepository.listBySource(sourceId, limit, offset);
    }
}
