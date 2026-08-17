package vn.ebs.collector.orchestrator.application.job;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.ebs.collector.orchestrator.application.port.out.CrawlJobRepository;
import vn.ebs.collector.orchestrator.application.port.out.JobDeadLetterRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceCursorRepository;
import vn.ebs.collector.orchestrator.application.port.out.SourceRepository;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobType;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;
import vn.ebs.collector.orchestrator.domain.job.JobDeadLetter;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceCursor;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Owns the dead-letter triage queue: opening entries, listing/reading them, redriving, and dismissing. */
@Service
public class DeadLetterService {

    private final JobDeadLetterRepository jobDeadLetterRepository;
    private final CrawlJobRepository crawlJobRepository;
    private final SourceRepository sourceRepository;
    private final SourceCursorRepository sourceCursorRepository;

    public DeadLetterService(JobDeadLetterRepository jobDeadLetterRepository,
                              CrawlJobRepository crawlJobRepository,
                              SourceRepository sourceRepository,
                              SourceCursorRepository sourceCursorRepository) {
        this.jobDeadLetterRepository = jobDeadLetterRepository;
        this.crawlJobRepository = crawlJobRepository;
        this.sourceRepository = sourceRepository;
        this.sourceCursorRepository = sourceCursorRepository;
    }

    @Transactional
    public JobDeadLetter open(JobDeadLetter entry) {
        return jobDeadLetterRepository.open(entry);
    }

    public List<JobDeadLetter> list(DeadLetterStatus status, int limit, int offset) {
        return jobDeadLetterRepository.list(status, limit, offset);
    }

    public JobDeadLetter get(UUID id) {
        return jobDeadLetterRepository.findById(id)
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.DEAD_LETTER_NOT_FOUND,
                        "Không tìm thấy dead-letter " + id));
    }

    @Transactional
    public CrawlJob redrive(UUID id, Integer overridePriority, Integer overrideMaxItems,
                             Integer overrideMaxAttempts, boolean resetCursor, String actor, String note) {
        JobDeadLetter entry = get(id);
        if (entry.status() != DeadLetterStatus.OPEN) {
            throw new OrchestratorException(OrchestratorErrorCode.DEAD_LETTER_NOT_OPEN,
                    "Dead-letter " + id + " không còn ở trạng thái OPEN (hiện tại: " + entry.status() + ")");
        }
        CrawlJob original = crawlJobRepository.findById(entry.jobId())
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.JOB_NOT_FOUND,
                        "Không tìm thấy job gốc " + entry.jobId() + " của dead-letter " + id));
        Source source = sourceRepository.findById(entry.sourceId())
                .orElseThrow(() -> new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_FOUND,
                        "Không tìm thấy source " + entry.sourceId()));
        if (source.status() != SourceStatus.ACTIVE) {
            throw new OrchestratorException(OrchestratorErrorCode.SOURCE_NOT_DISPATCHABLE,
                    "Source " + source.id() + " đang ở trạng thái " + source.status()
                            + " — chỉ source ACTIVE mới redrive được dead-letter");
        }

        CrawlJob draft = new CrawlJob(
                null,
                original.sourceId(),
                CrawlJobType.RETRY,
                original.route(),
                original.mode(),
                CrawlJobStatus.QUEUED,
                overridePriority != null ? overridePriority : original.priority(),
                overrideMaxItems != null ? overrideMaxItems : original.maxItems(),
                original.windowStart(),
                original.windowEnd(),
                original.deadlineSeconds(),
                original.correlationId(),
                actor,
                0,
                overrideMaxAttempts != null ? overrideMaxAttempts : original.maxAttempts(),
                0,
                Instant.now(),
                0, 0, 0, 0, 0,
                null, null,
                Instant.now(), null, null, null, null);
        CrawlJob insertedJob = crawlJobRepository.insert(draft);

        if (resetCursor) {
            sourceCursorRepository.delete(entry.sourceId(), SourceCursor.DEFAULT_TARGET_ID);
        }

        jobDeadLetterRepository.markRedriven(id, insertedJob.jobId(), actor, note, Instant.now());
        return insertedJob;
    }

    @Transactional
    public JobDeadLetter dismiss(UUID id, String actor, String note) {
        JobDeadLetter entry = get(id);
        if (entry.status() != DeadLetterStatus.OPEN) {
            throw new OrchestratorException(OrchestratorErrorCode.DEAD_LETTER_NOT_OPEN,
                    "Dead-letter " + id + " không còn ở trạng thái OPEN (hiện tại: " + entry.status() + ")");
        }
        return jobDeadLetterRepository.markDismissed(id, actor, note, Instant.now());
    }
}
