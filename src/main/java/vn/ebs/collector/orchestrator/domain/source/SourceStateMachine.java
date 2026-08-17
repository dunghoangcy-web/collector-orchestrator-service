package vn.ebs.collector.orchestrator.domain.source;

import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

public final class SourceStateMachine {

    public enum Action { ACTIVATE, PAUSE, DISABLE, RESET, ESCALATE_TO_ERROR }

    private static final Map<Action, Set<SourceStatus>> ALLOWED_FROM = new EnumMap<>(Action.class);
    private static final Map<Action, SourceStatus> TARGET = new EnumMap<>(Action.class);
    private static final Set<Action> RESETS_FAILURE_COUNTER = EnumSet.of(Action.ACTIVATE, Action.RESET);

    static {
        ALLOWED_FROM.put(Action.ACTIVATE, EnumSet.of(SourceStatus.DRAFT, SourceStatus.PAUSED, SourceStatus.ERROR));
        TARGET.put(Action.ACTIVATE, SourceStatus.ACTIVE);

        ALLOWED_FROM.put(Action.PAUSE, EnumSet.of(SourceStatus.ACTIVE));
        TARGET.put(Action.PAUSE, SourceStatus.PAUSED);

        ALLOWED_FROM.put(Action.DISABLE,
                EnumSet.of(SourceStatus.DRAFT, SourceStatus.ACTIVE, SourceStatus.PAUSED, SourceStatus.ERROR));
        TARGET.put(Action.DISABLE, SourceStatus.DISABLED);

        ALLOWED_FROM.put(Action.RESET, EnumSet.of(SourceStatus.DISABLED));
        TARGET.put(Action.RESET, SourceStatus.DRAFT);

        ALLOWED_FROM.put(Action.ESCALATE_TO_ERROR, EnumSet.of(SourceStatus.ACTIVE, SourceStatus.PAUSED));
        TARGET.put(Action.ESCALATE_TO_ERROR, SourceStatus.ERROR);
    }

    private SourceStateMachine() {
    }

    public static SourceStatus targetOf(Action action) {
        return TARGET.get(action);
    }

    public static Set<SourceStatus> allowedFrom(Action action) {
        return ALLOWED_FROM.get(action);
    }

    public static boolean canApply(SourceStatus current, Action action) {
        return allowedFrom(action).contains(current);
    }

    /** @throws OrchestratorException(INVALID_STATE_TRANSITION) when the transition is illegal. */
    public static SourceStatus apply(SourceStatus current, Action action) {
        if (!canApply(current, action)) {
            throw new OrchestratorException(OrchestratorErrorCode.INVALID_STATE_TRANSITION,
                    "Không thể chuyển source từ " + current + " qua hành động " + action);
        }
        return targetOf(action);
    }

    /** ACTIVATE and RESET both leave ERROR/DISABLED behind, so both clear the failure streak. */
    public static boolean resetsFailureCounter(Action action) {
        return RESETS_FAILURE_COUNTER.contains(action);
    }
}
