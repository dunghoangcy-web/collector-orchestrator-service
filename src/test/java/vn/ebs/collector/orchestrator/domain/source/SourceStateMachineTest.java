package vn.ebs.collector.orchestrator.domain.source;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.domain.source.SourceStateMachine.Action;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

class SourceStateMachineTest {

    @ParameterizedTest(name = "{0} --{1}--> {2}")
    @MethodSource("transitions")
    void appliesExactlyTheDocumentedTransitions(SourceStatus current, Action action, SourceStatus expected) {
        if (expected == null) {
            assertThatExceptionOfType(OrchestratorException.class)
                    .isThrownBy(() -> SourceStateMachine.apply(current, action))
                    .satisfies(ex -> assertThat(ex.code()).isEqualTo(OrchestratorErrorCode.INVALID_STATE_TRANSITION));
            assertThat(SourceStateMachine.canApply(current, action)).isFalse();
        } else {
            assertThat(SourceStateMachine.apply(current, action)).isEqualTo(expected);
            assertThat(SourceStateMachine.canApply(current, action)).isTrue();
        }
    }

    static Stream<Arguments> transitions() {
        return Stream.of(
                // ACTIVATE
                Arguments.of(SourceStatus.DRAFT, Action.ACTIVATE, SourceStatus.ACTIVE),
                Arguments.of(SourceStatus.ACTIVE, Action.ACTIVATE, null),
                Arguments.of(SourceStatus.PAUSED, Action.ACTIVATE, SourceStatus.ACTIVE),
                Arguments.of(SourceStatus.ERROR, Action.ACTIVATE, SourceStatus.ACTIVE),
                Arguments.of(SourceStatus.DISABLED, Action.ACTIVATE, null),
                // PAUSE
                Arguments.of(SourceStatus.DRAFT, Action.PAUSE, null),
                Arguments.of(SourceStatus.ACTIVE, Action.PAUSE, SourceStatus.PAUSED),
                Arguments.of(SourceStatus.PAUSED, Action.PAUSE, null),
                Arguments.of(SourceStatus.ERROR, Action.PAUSE, null),
                Arguments.of(SourceStatus.DISABLED, Action.PAUSE, null),
                // DISABLE
                Arguments.of(SourceStatus.DRAFT, Action.DISABLE, SourceStatus.DISABLED),
                Arguments.of(SourceStatus.ACTIVE, Action.DISABLE, SourceStatus.DISABLED),
                Arguments.of(SourceStatus.PAUSED, Action.DISABLE, SourceStatus.DISABLED),
                Arguments.of(SourceStatus.ERROR, Action.DISABLE, SourceStatus.DISABLED),
                Arguments.of(SourceStatus.DISABLED, Action.DISABLE, null),
                // RESET
                Arguments.of(SourceStatus.DRAFT, Action.RESET, null),
                Arguments.of(SourceStatus.ACTIVE, Action.RESET, null),
                Arguments.of(SourceStatus.PAUSED, Action.RESET, null),
                Arguments.of(SourceStatus.ERROR, Action.RESET, null),
                Arguments.of(SourceStatus.DISABLED, Action.RESET, SourceStatus.DRAFT),
                // ESCALATE_TO_ERROR
                Arguments.of(SourceStatus.DRAFT, Action.ESCALATE_TO_ERROR, null),
                Arguments.of(SourceStatus.ACTIVE, Action.ESCALATE_TO_ERROR, SourceStatus.ERROR),
                Arguments.of(SourceStatus.PAUSED, Action.ESCALATE_TO_ERROR, SourceStatus.ERROR),
                Arguments.of(SourceStatus.ERROR, Action.ESCALATE_TO_ERROR, null),
                Arguments.of(SourceStatus.DISABLED, Action.ESCALATE_TO_ERROR, null)
        );
    }

    @ParameterizedTest
    @EnumSource(Action.class)
    void everyActionHasATargetAndAtLeastOneAllowedSourceStatus(Action action) {
        assertThat(SourceStateMachine.targetOf(action)).isNotNull();
        assertThat(SourceStateMachine.allowedFrom(action)).isNotEmpty();
    }

    @Test
    void onlyActivateAndResetClearTheFailureCounter() {
        assertThat(SourceStateMachine.resetsFailureCounter(Action.ACTIVATE)).isTrue();
        assertThat(SourceStateMachine.resetsFailureCounter(Action.RESET)).isTrue();
        assertThat(SourceStateMachine.resetsFailureCounter(Action.PAUSE)).isFalse();
        assertThat(SourceStateMachine.resetsFailureCounter(Action.DISABLE)).isFalse();
        assertThat(SourceStateMachine.resetsFailureCounter(Action.ESCALATE_TO_ERROR)).isFalse();
    }
}
