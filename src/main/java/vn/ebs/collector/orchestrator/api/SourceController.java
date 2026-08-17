package vn.ebs.collector.orchestrator.api;

import jakarta.validation.Valid;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import vn.ebs.collector.orchestrator.api.dto.CreateSourceRequest;
import vn.ebs.collector.orchestrator.api.dto.SourceResponse;
import vn.ebs.collector.orchestrator.api.dto.SourceReadinessResponse;
import vn.ebs.collector.orchestrator.api.dto.UpdateSourceRequest;
import vn.ebs.collector.orchestrator.application.source.CreateSourceCommand;
import vn.ebs.collector.orchestrator.application.source.SourceRegistryService;
import vn.ebs.collector.orchestrator.application.source.SourceReadinessService;
import vn.ebs.collector.orchestrator.application.source.UpdateSourceCommand;
import vn.ebs.collector.orchestrator.domain.source.Source;
import vn.ebs.collector.orchestrator.domain.source.SourceStatus;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/collector/sources")
@Profile("api")
public class SourceController {

    private final SourceRegistryService sourceRegistryService;
    private final SourceReadinessService sourceReadinessService;

    public SourceController(SourceRegistryService sourceRegistryService,
                            SourceReadinessService sourceReadinessService) {
        this.sourceRegistryService = sourceRegistryService;
        this.sourceReadinessService = sourceReadinessService;
    }

    @PostMapping
    public ResponseEntity<SourceResponse> create(@Valid @RequestBody CreateSourceRequest request) {
        Source created = sourceRegistryService.create(new CreateSourceCommand(
                request.name(), request.sourceType(), request.baseUrl(), request.allowedDomains(),
                request.crawlMethod(), request.respectRobotsTxt(), request.allowHeuristicFallback(),
                request.objective(), request.defaultPriority(), request.defaultMaxItems(), request.failureThreshold()));
        return ResponseEntity.status(HttpStatus.CREATED).body(SourceResponse.from(created));
    }

    @GetMapping
    public List<SourceResponse> list(@RequestParam(required = false) SourceStatus status,
                                      @RequestParam(defaultValue = "50") int limit,
                                      @RequestParam(defaultValue = "0") int offset) {
        return sourceRegistryService.list(status, limit, offset).stream().map(SourceResponse::from).toList();
    }

    @GetMapping("/{id}")
    public SourceResponse get(@PathVariable UUID id) {
        return SourceResponse.from(sourceRegistryService.get(id));
    }

    @GetMapping("/{id}/readiness")
    public SourceReadinessResponse readiness(@PathVariable UUID id) {
        return SourceReadinessResponse.from(sourceReadinessService.check(id));
    }

    @PatchMapping("/{id}")
    public SourceResponse update(@PathVariable UUID id, @Valid @RequestBody UpdateSourceRequest request) {
        Source updated = sourceRegistryService.update(id, new UpdateSourceCommand(
                request.name(), request.sourceType(), request.baseUrl(), request.allowedDomains(),
                request.crawlMethod(), request.respectRobotsTxt(), request.allowHeuristicFallback(),
                request.objective(), request.defaultPriority(), request.defaultMaxItems(),
                request.failureThreshold()));
        return SourceResponse.from(updated);
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable UUID id) {
        sourceRegistryService.delete(id);
        return ResponseEntity.noContent().build();
    }
}
