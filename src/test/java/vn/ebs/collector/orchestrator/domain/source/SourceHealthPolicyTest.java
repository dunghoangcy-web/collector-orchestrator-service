package vn.ebs.collector.orchestrator.domain.source;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import vn.ebs.collector.orchestrator.domain.job.CrawlJobStatus;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class SourceHealthPolicyTest {

    @ParameterizedTest(name = "{0} published={1} -> {2}")
    @MethodSource("signals")
    void signalForMatchesTheTruthTable(CrawlJobStatus status, int published, SourceHealthSignal expected) {
        assertThat(SourceHealthPolicy.signalFor(status, published)).isEqualTo(expected);
    }

    static Stream<Arguments> signals() {
        return Stream.of(
                Arguments.of(CrawlJobStatus.COMPLETED, 0, SourceHealthSignal.RECOVERY),
                Arguments.of(CrawlJobStatus.COMPLETED, 7, SourceHealthSignal.RECOVERY),
                Arguments.of(CrawlJobStatus.PARTIAL_SUCCESS, 0, SourceHealthSignal.FAILURE),
                Arguments.of(CrawlJobStatus.PARTIAL_SUCCESS, 7, SourceHealthSignal.RECOVERY),
                Arguments.of(CrawlJobStatus.FAILED, 0, SourceHealthSignal.FAILURE),
                Arguments.of(CrawlJobStatus.DEAD_LETTERED, 0, SourceHealthSignal.FAILURE),
                Arguments.of(CrawlJobStatus.CANCELLED, 0, SourceHealthSignal.NEUTRAL),
                Arguments.of(CrawlJobStatus.QUEUED, 0, SourceHealthSignal.NEUTRAL),
                Arguments.of(CrawlJobStatus.DISPATCHED, 0, SourceHealthSignal.NEUTRAL),
                Arguments.of(CrawlJobStatus.RUNNING, 0, SourceHealthSignal.NEUTRAL)
        );
    }

    @ParameterizedTest
    @EnumSource(CrawlJobStatus.class)
    void signalForIsDefinedForEveryStatus(CrawlJobStatus status) {
        assertThat(SourceHealthPolicy.signalFor(status, 0)).isNotNull();
    }

    @Test
    void breachesThresholdBoundaries() {
        assertThat(SourceHealthPolicy.breachesThreshold(4, 5)).isFalse();
        assertThat(SourceHealthPolicy.breachesThreshold(5, 5)).isTrue();
        assertThat(SourceHealthPolicy.breachesThreshold(6, 5)).isTrue();
        assertThat(SourceHealthPolicy.breachesThreshold(0, 1)).isFalse();
        assertThat(SourceHealthPolicy.breachesThreshold(1, 1)).isTrue();
    }

    @ParameterizedTest
    @EnumSource(SourceStatus.class)
    void shouldEscalateOnlyFromActiveOrPaused(SourceStatus status) {
        boolean expected = status == SourceStatus.ACTIVE || status == SourceStatus.PAUSED;
        assertThat(SourceHealthPolicy.shouldEscalate(status, 5, 5)).isEqualTo(expected);
    }
}
