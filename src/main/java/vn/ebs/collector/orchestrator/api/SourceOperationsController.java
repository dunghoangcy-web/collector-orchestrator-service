package vn.ebs.collector.orchestrator.api;

import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import vn.ebs.collector.orchestrator.api.dto.SourceCursorResponse;
import vn.ebs.collector.orchestrator.api.dto.SourceLifecycleActionRequest;
import vn.ebs.collector.orchestrator.api.dto.SourceResponse;
import vn.ebs.collector.orchestrator.api.dto.SourceStatusHistoryResponse;
import vn.ebs.collector.orchestrator.application.source.SourceCursorService;
import vn.ebs.collector.orchestrator.application.source.SourceLifecycleService;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/collector/sources/{id}")
@Profile("api")
public class SourceOperationsController {

    private final SourceLifecycleService sourceLifecycleService;
    private final SourceCursorService sourceCursorService;

    public SourceOperationsController(SourceLifecycleService sourceLifecycleService,
                                       SourceCursorService sourceCursorService) {
        this.sourceLifecycleService = sourceLifecycleService;
        this.sourceCursorService = sourceCursorService;
    }

    @PostMapping("/activate")
    public SourceResponse activate(@PathVariable UUID id, @Valid @RequestBody(required = false) SourceLifecycleActionRequest request) {
        SourceLifecycleActionRequest body = request != null ? request : SourceLifecycleActionRequest.EMPTY;
        return SourceResponse.from(sourceLifecycleService.activate(id, body.actor(), body.note()));
    }

    @PostMapping("/pause")
    public SourceResponse pause(@PathVariable UUID id, @Valid @RequestBody(required = false) SourceLifecycleActionRequest request) {
        SourceLifecycleActionRequest body = request != null ? request : SourceLifecycleActionRequest.EMPTY;
        return SourceResponse.from(sourceLifecycleService.pause(id, body.actor(), body.note()));
    }

    @PostMapping("/disable")
    public SourceResponse disable(@PathVariable UUID id, @Valid @RequestBody(required = false) SourceLifecycleActionRequest request) {
        SourceLifecycleActionRequest body = request != null ? request : SourceLifecycleActionRequest.EMPTY;
        return SourceResponse.from(sourceLifecycleService.disable(id, body.actor(), body.note()));
    }

    @PostMapping("/reset")
    public SourceResponse reset(@PathVariable UUID id, @Valid @RequestBody(required = false) SourceLifecycleActionRequest request) {
        SourceLifecycleActionRequest body = request != null ? request : SourceLifecycleActionRequest.EMPTY;
        return SourceResponse.from(sourceLifecycleService.reset(id, body.actor(), body.note()));
    }

    @GetMapping("/status-history")
    public List<SourceStatusHistoryResponse> statusHistory(@PathVariable UUID id,
                                                            @RequestParam(defaultValue = "50") int limit,
                                                            @RequestParam(defaultValue = "0") int offset) {
        return sourceLifecycleService.history(id, limit, offset).stream()
                .map(SourceStatusHistoryResponse::from).toList();
    }

    @GetMapping("/cursor")
    public SourceCursorResponse cursor(@PathVariable UUID id) {
        return sourceCursorService.get(id)
                .map(SourceCursorResponse::from)
                .orElseGet(() -> SourceCursorResponse.empty(id));
    }

    @DeleteMapping("/cursor")
    public ResponseEntity<Void> resetCursor(@PathVariable UUID id) {
        sourceCursorService.reset(id);
        return ResponseEntity.noContent().build();
    }
}
