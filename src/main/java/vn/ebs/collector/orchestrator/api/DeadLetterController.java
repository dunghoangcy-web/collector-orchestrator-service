package vn.ebs.collector.orchestrator.api;

import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import vn.ebs.collector.orchestrator.api.dto.CrawlJobResponse;
import vn.ebs.collector.orchestrator.api.dto.DismissDeadLetterRequest;
import vn.ebs.collector.orchestrator.api.dto.JobDeadLetterResponse;
import vn.ebs.collector.orchestrator.api.dto.RedriveDeadLetterRequest;
import vn.ebs.collector.orchestrator.application.job.DeadLetterService;
import vn.ebs.collector.orchestrator.domain.job.CrawlJob;
import vn.ebs.collector.orchestrator.domain.job.DeadLetterStatus;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/collector/dead-letter-jobs")
@Profile("api")
public class DeadLetterController {

    private final DeadLetterService deadLetterService;

    public DeadLetterController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    @GetMapping
    public List<JobDeadLetterResponse> list(@RequestParam(required = false) DeadLetterStatus status,
                                             @RequestParam(defaultValue = "50") int limit,
                                             @RequestParam(defaultValue = "0") int offset) {
        return deadLetterService.list(status, limit, offset).stream()
                .map(JobDeadLetterResponse::from)
                .toList();
    }

    @GetMapping("/{id}")
    public JobDeadLetterResponse get(@PathVariable UUID id) {
        return JobDeadLetterResponse.from(deadLetterService.get(id));
    }

    @PostMapping("/{id}/redrive")
    public ResponseEntity<CrawlJobResponse> redrive(@PathVariable UUID id,
            @Valid @RequestBody(required = false) RedriveDeadLetterRequest request) {
        RedriveDeadLetterRequest body = request != null ? request : RedriveDeadLetterRequest.EMPTY;
        CrawlJob redrivenJob = deadLetterService.redrive(id, body.priority(), body.maxItems(),
                body.maxAttempts(), Boolean.TRUE.equals(body.resetCursor()), body.actor(), body.note());
        // A freshly redriven job has no attempts yet — it has not been dispatched.
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(CrawlJobResponse.from(redrivenJob, List.of()));
    }

    @PostMapping("/{id}/dismiss")
    public JobDeadLetterResponse dismiss(@PathVariable UUID id,
            @Valid @RequestBody(required = false) DismissDeadLetterRequest request) {
        DismissDeadLetterRequest body = request != null ? request : DismissDeadLetterRequest.EMPTY;
        return JobDeadLetterResponse.from(deadLetterService.dismiss(id, body.actor(), body.note()));
    }
}
