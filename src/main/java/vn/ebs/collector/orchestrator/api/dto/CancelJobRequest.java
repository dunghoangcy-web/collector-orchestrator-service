package vn.ebs.collector.orchestrator.api.dto;

import jakarta.validation.constraints.Size;

public record CancelJobRequest(
        @Size(max = 128) String actor,
        @Size(max = 1000) String note
) {
    public static final CancelJobRequest EMPTY = new CancelJobRequest(null, null);
}
