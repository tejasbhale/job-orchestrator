package com.orchestrator.domain;

import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

import org.springframework.stereotype.Component;

/**
 * Explicit, table-driven state machine governing legal job lifecycle transitions.
 *
 * <p>The transition table is the single source of truth for what the engine permits. It is
 * pure logic with no external dependencies, so it can be unit-tested in isolation and reused
 * by both the API layer (which creates jobs in QUEUED) and the dispatcher workers (which move
 * jobs through RUNNING/RETRYING/COMPLETED/DEAD_LETTERED).
 *
 * <pre>
 *   QUEUED        -> RUNNING
 *   RUNNING       -> COMPLETED | RETRYING | DEAD_LETTERED
 *   RETRYING      -> RUNNING
 *   COMPLETED     -> (terminal)
 *   DEAD_LETTERED -> (terminal)
 * </pre>
 *
 * Dead-lettering always happens from RUNNING, at the moment a worker observes the final failed
 * attempt. RETRYING is purely a "waiting for backoff" holding state; the only thing that can
 * happen to it is being re-dispatched (RETRYING -> RUNNING).
 */
@Component
public class JobStateMachine {

    private static final Map<JobState, Set<JobState>> ALLOWED = new EnumMap<>(JobState.class);

    static {
        ALLOWED.put(JobState.QUEUED, EnumSet.of(JobState.RUNNING));
        ALLOWED.put(JobState.RUNNING, EnumSet.of(JobState.COMPLETED, JobState.RETRYING, JobState.DEAD_LETTERED));
        ALLOWED.put(JobState.RETRYING, EnumSet.of(JobState.RUNNING));
        ALLOWED.put(JobState.COMPLETED, EnumSet.noneOf(JobState.class));
        ALLOWED.put(JobState.DEAD_LETTERED, EnumSet.noneOf(JobState.class));
    }

    /**
     * @return true if {@code from -> to} is a permitted transition. A self-transition
     *         (from == to) is never permitted.
     */
    public boolean canTransition(JobState from, JobState to) {
        if (from == null || to == null) {
            return false;
        }
        return ALLOWED.getOrDefault(from, EnumSet.noneOf(JobState.class)).contains(to);
    }

    /**
     * Enforces a transition, throwing if it is illegal.
     *
     * @throws InvalidStateTransitionException if {@code from -> to} is not permitted
     */
    public void validateTransition(JobState from, JobState to) {
        if (!canTransition(from, to)) {
            throw new InvalidStateTransitionException(from, to);
        }
    }

    /**
     * @return the set of states reachable from {@code state} in one step (empty if terminal).
     */
    public Set<JobState> allowedTargets(JobState state) {
        return EnumSet.copyOf(ALLOWED.getOrDefault(state, EnumSet.noneOf(JobState.class)));
    }
}
