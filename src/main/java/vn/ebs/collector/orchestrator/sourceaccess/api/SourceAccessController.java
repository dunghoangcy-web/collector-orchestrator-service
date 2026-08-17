package vn.ebs.collector.orchestrator.sourceaccess.api;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import vn.ebs.collector.orchestrator.sourceaccess.application.*;
import vn.ebs.collector.orchestrator.sourceaccess.domain.AccessTypes.*;
import vn.ebs.collector.orchestrator.sourceaccess.config.SourceAccessProperties;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
public class SourceAccessController {
    private final SourceAccessAdminService admin;
    private final AccessAllocationService allocation;
    private final AccessGrantService grants;
    private final SourceAccessProperties properties;

    public SourceAccessController(SourceAccessAdminService admin, AccessAllocationService allocation,
                                  AccessGrantService grants, SourceAccessProperties properties) {
        this.admin=admin; this.allocation=allocation; this.grants=grants; this.properties=properties;
    }

    @PostMapping("/api/v1/collector/access-accounts")
    public ResponseEntity<?> createAccount(@Valid @RequestBody CreateAccount body) {
        return ResponseEntity.status(201).body(admin.createAccount(body.provider(),body.displayName(),
                body.externalIdentityMasked(),body.owner(),body.metadata()));
    }
    @GetMapping("/api/v1/collector/access-accounts")
    public List<?> accounts() { return admin.listAccounts(); }

    @PostMapping("/api/v1/collector/access-accounts/{accountId}/credentials")
    public ResponseEntity<?> createCredential(@PathVariable UUID accountId, @Valid @RequestBody CreateCredential body) {
        byte[] material=body.secret().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        return ResponseEntity.status(201).body(admin.createApiKey(accountId,material,body.expiresAt()));
    }

    @PostMapping("/api/v1/collector/access-profiles")
    public ResponseEntity<?> createProfile(@Valid @RequestBody CreateProfile body) {
        return ResponseEntity.status(201).body(admin.createProfile(body.accountId(),body.name(),body.provider(),
                body.authType(),body.credentialId(),body.maxConcurrency(),body.accessConfig()));
    }
    @GetMapping("/api/v1/collector/access-profiles")
    public List<?> profiles() { return admin.listProfiles(); }
    @PatchMapping("/api/v1/collector/access-profiles/{id}")
    public Object updateProfile(@PathVariable UUID id,@RequestBody UpdateProfile body) {
        return admin.updateProfile(id,body.lifecycleStatus(),body.healthStatus(),body.maxConcurrency(),body.cooldownUntil());
    }
    @GetMapping("/api/v1/collector/access-sessions")
    public List<?> sessions(@RequestParam(required=false) UUID profileId) { return admin.listSessions(profileId); }

    @PutMapping("/api/v1/collector/sources/{sourceId}/access-bindings/{profileId}")
    public ResponseEntity<Void> bind(@PathVariable UUID sourceId,@PathVariable UUID profileId,
                                     @RequestBody BindSource body) {
        admin.bindSource(sourceId,profileId,body.priority()); return ResponseEntity.noContent().build();
    }

    @PostMapping("/api/v1/collector/authentication-tasks")
    public ResponseEntity<?> authenticationTask(@Valid @RequestBody CreateAuthenticationTask body,
                                                @RequestHeader(value="X-Correlation-ID",required=false) String correlation) {
        String corr=correlation==null?UUID.randomUUID().toString():correlation;
        return ResponseEntity.status(201).body(admin.createAuthenticationTask(body.profileId(),body.reason(),body.createdBy(),corr));
    }
    @GetMapping("/api/v1/collector/authentication-tasks")
    public List<?> authenticationTasks() { return admin.listAuthenticationTasks(); }
    @PostMapping("/api/v1/collector/authentication-tasks/{id}/claim")
    public ResponseEntity<Void> claim(@PathVariable UUID id,@Valid @RequestBody ClaimTask body) {
        admin.claimAuthenticationTask(id,body.token(),body.helperId()); return ResponseEntity.noContent().build();
    }
    @PostMapping(value="/api/v1/collector/authentication-tasks/{id}/session-artifact",consumes=MediaType.APPLICATION_OCTET_STREAM_VALUE)
    public ResponseEntity<?> upload(@PathVariable UUID id,@RequestHeader("X-Upload-Token") String token,
                                    @RequestHeader("X-Artifact-Type") ArtifactType type,
                                    @RequestHeader(value="X-Artifact-Version",defaultValue="1") int version,
                                    @RequestHeader(value="X-Artifact-Content-Type",defaultValue="application/json") String contentType,
                                    @RequestBody byte[] artifact) {
        return ResponseEntity.status(201).body(admin.uploadSessionArtifact(id,token,type,version,contentType,artifact));
    }
    @PostMapping("/api/v1/collector/authentication-tasks/{id}/fail")
    public ResponseEntity<Void> failTask(@PathVariable UUID id,@RequestBody FailTask body) {
        admin.failAuthenticationTask(id,body.failureCode()); return ResponseEntity.noContent().build();
    }
    @GetMapping("/api/v1/collector/access-monitoring/leases")
    public List<?> leases(@RequestParam(defaultValue="true") boolean activeOnly) { return admin.listLeases(activeOnly); }
    @GetMapping("/api/v1/collector/access-monitoring/health-events")
    public List<?> healthEvents(@RequestParam(required=false) UUID profileId) { return admin.listHealthEvents(profileId); }

    @PostMapping("/internal/v1/access-leases/allocate")
    public ResponseEntity<?> allocate(@Valid @RequestBody AllocateAccess body) {
        AllocationOutcome result=allocation.allocate(new AllocationRequest(body.sourceId(),body.jobId(),body.executionId(),
                body.holder(),body.provider(),body.authType(),body.pinnedProfileId(),Duration.ofSeconds(properties.leaseTtlSeconds())));
        return result.allocated()?ResponseEntity.status(201).body(result):ResponseEntity.status(409).body(result);
    }
    @PostMapping("/internal/v1/access-leases/{id}/grant")
    public Object grant(@PathVariable UUID id,@Valid @RequestBody GrantAccess body) {
        return grants.grant(id,body.executionId(),body.holder());
    }
    @PostMapping("/internal/v1/collector/executions/{executionId}/heartbeat")
    public ResponseEntity<Void> heartbeat(@PathVariable UUID executionId,@Valid @RequestBody Heartbeat body) {
        return allocation.heartbeat(executionId,body.holder(),Duration.ofSeconds(properties.leaseTtlSeconds()))
                ?ResponseEntity.noContent().build():ResponseEntity.notFound().build();
    }
    @PostMapping("/internal/v1/access-leases/{id}/release")
    public ResponseEntity<Void> release(@PathVariable UUID id,@Valid @RequestBody ReleaseLease body) {
        return allocation.release(id,body.holder(),body.reason())?ResponseEntity.noContent().build():ResponseEntity.notFound().build();
    }
    @PostMapping("/internal/v1/access-leases/{id}/health")
    public ResponseEntity<Void> health(@PathVariable UUID id,@RequestBody HealthReport body,
                                       @RequestHeader(value="X-Correlation-ID",required=false) String correlation) {
        grants.reportHealth(id,body.eventType(),body.healthStatus()==null?null:body.healthStatus().name(),
                body.authStatus()==null?null:body.authStatus().name(),body.cooldownSeconds(),correlation);
        return ResponseEntity.noContent().build();
    }

    public record CreateAccount(@NotNull Provider provider,@NotBlank String displayName,String externalIdentityMasked,
                                String owner,Map<String,Object> metadata) {}
    public record CreateCredential(@NotBlank String secret,Instant expiresAt) {}
    public record CreateProfile(@NotNull UUID accountId,@NotBlank String name,@NotNull Provider provider,
                                @NotNull AuthType authType,UUID credentialId,@Min(1) @Max(1000) int maxConcurrency,
                                Map<String,Object> accessConfig) {}
    public record UpdateProfile(LifecycleStatus lifecycleStatus,HealthStatus healthStatus,
                                @Min(1) @Max(1000) Integer maxConcurrency,Instant cooldownUntil) {}
    public record BindSource(@Min(0) int priority) {}
    public record CreateAuthenticationTask(@NotNull UUID profileId,@NotNull AuthenticationReason reason,String createdBy) {}
    public record ClaimTask(@NotBlank String token,@NotBlank String helperId) {}
    public record AllocateAccess(@NotNull UUID sourceId,@NotNull UUID jobId,@NotNull UUID executionId,@NotBlank String holder,
                                 @NotNull Provider provider,@NotNull AuthType authType,UUID pinnedProfileId) {}
    public record GrantAccess(@NotNull UUID executionId,@NotBlank String holder) {}
    public record Heartbeat(@NotBlank String holder) {}
    public record ReleaseLease(@NotBlank String holder,@NotBlank String reason) {}
    public record HealthReport(@NotBlank String eventType,HealthStatus healthStatus,AuthStatus authStatus,
                               @PositiveOrZero Integer cooldownSeconds) {}
    public record FailTask(@NotBlank String failureCode) {}
}
