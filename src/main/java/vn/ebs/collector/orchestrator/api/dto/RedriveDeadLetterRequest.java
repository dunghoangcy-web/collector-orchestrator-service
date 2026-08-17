package vn.ebs.collector.orchestrator.api.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;

public record RedriveDeadLetterRequest(
        @Min(1) @Max(10) Integer priority,
        @Min(1) @Max(2000) Integer maxItems,
        @Min(1) Integer maxAttempts,
        Boolean resetCursor,
        @Size(max = 128) String actor,
        @Size(max = 1000) String note
) {
    public static final RedriveDeadLetterRequest EMPTY =
            new RedriveDeadLetterRequest(null, null, null, null, null, null);
}
