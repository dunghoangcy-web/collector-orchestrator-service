package vn.ebs.collector.orchestrator.api;

import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import vn.ebs.collector.orchestrator.api.dto.CancelJobRequest;
import vn.ebs.collector.orchestrator.api.dto.CrawlJobResponse;
import vn.ebs.collector.orchestrator.api.dto.TriggerCrawlJobRequest;
import vn.ebs.collector.orchestrator.api.dto.TriggerCrawlJobResponse;
import vn.ebs.collector.orchestrator.application.job.JobCancellationService;
import vn.ebs.collector.orchestrator.application.job.JobQueryService;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobCommand;
import vn.ebs.collector.orchestrator.application.job.TriggerCrawlJobService;
import vn.ebs.collector.orchestrator.application.job.TriggerResult;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobMode;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/collector/crawl-jobs")
@Profile("api")
public class CrawlJobController {

    private final TriggerCrawlJobService triggerCrawlJobService;
    private final JobQueryService jobQueryService;
    private final JobCancellationService jobCancellationService;

    public CrawlJobController(TriggerCrawlJobService triggerCrawlJobService, JobQueryService jobQueryService,
                               JobCancellationService jobCancellationService) {
        this.triggerCrawlJobService = triggerCrawlJobService;
        this.jobQueryService = jobQueryService;
        this.jobCancellationService = jobCancellationService;
    }

    @PostMapping
    public ResponseEntity<TriggerCrawlJobResponse> trigger(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestHeader(value = "X-Correlation-ID", required = false) String correlationIdHeader,
            @Valid @RequestBody TriggerCrawlJobRequest request) {
        String correlationId = correlationIdHeader != null && !correlationIdHeader.isBlank()
                ? correlationIdHeader : UUID.randomUUID().toString();
        TriggerCrawlJobCommand command = new TriggerCrawlJobCommand(
                request.sourceIds(),
                request.mode() != null ? request.mode() : CrawlJobMode.INCREMENTAL,
                request.maxItems(),
                request.priority(),
                request.windowStart(),
                request.windowEnd(),
                request.deadlineSeconds(),
                request.requestedBy(),
                correlationId,
                idempotencyKey);
        TriggerResult result = triggerCrawlJobService.trigger(command);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(TriggerCrawlJobResponse.from(result));
    }

    @GetMapping("/{jobId}")
    public CrawlJobResponse get(@PathVariable UUID jobId) {
        CrawlJob job = jobQueryService.getJob(jobId);
        return CrawlJobResponse.from(job, jobQueryService.getAttempts(jobId));
    }

    @GetMapping
    public List<CrawlJobResponse> listBySource(@RequestParam UUID sourceId,
                                                @RequestParam(defaultValue = "50") int limit,
                                                @RequestParam(defaultValue = "0") int offset) {
        return jobQueryService.listBySource(sourceId, limit, offset).stream()
                .map(job -> CrawlJobResponse.from(job, jobQueryService.getAttempts(job.jobId())))
                .toList();
    }

    @PostMapping("/{jobId}/cancel")
    public CrawlJobResponse cancel(@PathVariable UUID jobId,
                                    @Valid @RequestBody(required = false) CancelJobRequest request) {
        CancelJobRequest body = request != null ? request : CancelJobRequest.EMPTY;
        CrawlJob cancelledJob = jobCancellationService.cancel(jobId, body.actor(), body.note());
        return CrawlJobResponse.from(cancelledJob, jobQueryService.getAttempts(jobId));
    }
}
