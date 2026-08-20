package com.orchestrator.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.EnumSet;
import java.util.Set;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

class JobStateMachineTest {

    private final JobStateMachine sm = new JobStateMachine();

    // The full set of transitions the engine is supposed to allow. Every other ordered pair
    // (including self-transitions) must be rejected. Keeping this list here, independent of the
    // production table, means a mistake in the machine can't quietly agree with a mistake here.
    static Stream<Arguments> validTransitions() {
        return Stream.of(
                Arguments.of(JobState.QUEUED, JobState.RUNNING),
                Arguments.of(JobState.RUNNING, JobState.COMPLETED),
                Arguments.of(JobState.RUNNING, JobState.RETRYING),
                Arguments.of(JobState.RUNNING, JobState.DEAD_LETTERED),
                Arguments.of(JobState.RETRYING, JobState.RUNNING));
    }

    @Nested
    @DisplayName("valid transitions")
    class Valid {

        @ParameterizedTest(name = "{0} -> {1} is allowed")
        @MethodSource("com.orchestrator.domain.JobStateMachineTest#validTransitions")
        void canTransitionReturnsTrue(JobState from, JobState to) {
            assertThat(sm.canTransition(from, to)).isTrue();
        }

        @ParameterizedTest(name = "{0} -> {1} does not throw")
        @MethodSource("com.orchestrator.domain.JobStateMachineTest#validTransitions")
        void validateTransitionDoesNotThrow(JobState from, JobState to) {
            assertThatCode(() -> sm.validateTransition(from, to)).doesNotThrowAnyException();
        }
    }

    @Nested
    @DisplayName("invalid transitions")
    class Invalid {

        @Test
        @DisplayName("every pair not in the allow-list is rejected (incl. self-transitions)")
        void everyDisallowedPairIsRejected() {
            Set<String> allowed = validTransitions()
                    .map(a -> a.get()[0] + "->" + a.get()[1])
                    .collect(java.util.stream.Collectors.toSet());

            for (JobState from : JobState.values()) {
                for (JobState to : JobState.values()) {
                    boolean expectedAllowed = allowed.contains(from + "->" + to);
                    assertThat(sm.canTransition(from, to))
                            .as("%s -> %s", from, to)
                            .isEqualTo(expectedAllowed);
                }
            }
        }

        @Test
        @DisplayName("COMPLETED -> RUNNING is rejected (the canonical illegal transition)")
        void completedToRunningIsRejected() {
            assertThat(sm.canTransition(JobState.COMPLETED, JobState.RUNNING)).isFalse();
            assertThatThrownBy(() -> sm.validateTransition(JobState.COMPLETED, JobState.RUNNING))
                    .isInstanceOf(InvalidStateTransitionException.class)
                    .hasMessageContaining("COMPLETED -> RUNNING");
        }

        @Test
        @DisplayName("DEAD_LETTERED is terminal: no transition out of it is allowed")
        void deadLetteredIsTerminal() {
            for (JobState to : JobState.values()) {
                assertThat(sm.canTransition(JobState.DEAD_LETTERED, to))
                        .as("DEAD_LETTERED -> %s", to)
                        .isFalse();
            }
        }

        @Test
        @DisplayName("cannot skip RUNNING: QUEUED -> COMPLETED is rejected")
        void queuedToCompletedIsRejected() {
            assertThatThrownBy(() -> sm.validateTransition(JobState.QUEUED, JobState.COMPLETED))
                    .isInstanceOf(InvalidStateTransitionException.class);
        }

        @Test
        @DisplayName("null operands are rejected, not NPE")
        void nullsAreRejected() {
            assertThat(sm.canTransition(null, JobState.RUNNING)).isFalse();
            assertThat(sm.canTransition(JobState.QUEUED, null)).isFalse();
            assertThat(sm.canTransition(null, null)).isFalse();
        }

        @Test
        @DisplayName("exception carries the offending from/to states")
        void exceptionCarriesStates() {
            InvalidStateTransitionException ex = catchTransition(JobState.COMPLETED, JobState.QUEUED);
            assertThat(ex.getFrom()).isEqualTo(JobState.COMPLETED);
            assertThat(ex.getTo()).isEqualTo(JobState.QUEUED);
        }

        private InvalidStateTransitionException catchTransition(JobState from, JobState to) {
            try {
                sm.validateTransition(from, to);
            } catch (InvalidStateTransitionException e) {
                return e;
            }
            throw new AssertionError("expected transition to be rejected: " + from + " -> " + to);
        }
    }

    @Nested
    @DisplayName("terminal-state classification")
    class Terminal {

        @ParameterizedTest
        @EnumSource(value = JobState.class, names = {"COMPLETED", "DEAD_LETTERED"})
        void terminalStatesHaveNoOutgoingTransitions(JobState state) {
            assertThat(state.isTerminal()).isTrue();
            assertThat(sm.allowedTargets(state)).isEmpty();
        }

        @ParameterizedTest
        @EnumSource(value = JobState.class, names = {"QUEUED", "RUNNING", "RETRYING"})
        void nonTerminalStatesHaveOutgoingTransitions(JobState state) {
            assertThat(state.isTerminal()).isFalse();
            assertThat(sm.allowedTargets(state)).isNotEmpty();
        }
    }

    @Test
    @DisplayName("allowedTargets returns a defensive copy that cannot mutate the machine")
    void allowedTargetsIsDefensiveCopy() {
        Set<JobState> targets = sm.allowedTargets(JobState.RUNNING);
        targets.clear();
        // Original table must be unaffected.
        assertThat(sm.allowedTargets(JobState.RUNNING))
                .isEqualTo(EnumSet.of(JobState.COMPLETED, JobState.RETRYING, JobState.DEAD_LETTERED));
    }
}
