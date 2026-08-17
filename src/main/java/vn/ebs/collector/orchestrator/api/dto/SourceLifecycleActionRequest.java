package vn.ebs.collector.orchestrator.api.dto;

import jakarta.validation.constraints.Size;

public record SourceLifecycleActionRequest(
        @Size(max = 128) String actor,
        @Size(max = 1000) String note
) {
    public static final SourceLifecycleActionRequest EMPTY = new SourceLifecycleActionRequest(null, null);
}
