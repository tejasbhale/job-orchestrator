package com.orchestrator.domain;

/**
 * The lifecycle states a job can occupy.
 *
 * <p>QUEUED        - accepted and waiting on the queue to be picked up by a worker.
 * <p>RUNNING       - claimed by a worker and being dispatched to the downstream service.
 * <p>RETRYING      - a dispatch attempt failed but attempts remain; waiting for backoff.
 * <p>COMPLETED     - dispatched successfully. Terminal.
 * <p>DEAD_LETTERED - retries exhausted (or unrecoverable failure). Terminal.
 *
 * <p>Note: there is deliberately no separate {@code FAILED} state. A failure is not a
 * resting state in this engine — every failed attempt resolves immediately into either
 * RETRYING (more attempts remain) or DEAD_LETTERED (none do). Keeping FAILED out of the
 * enum removes an ambiguous state that would otherwise need its own transition rules.
 */
public enum JobState {
    QUEUED,
    RUNNING,
    RETRYING,
    COMPLETED,
    DEAD_LETTERED;

    /**
     * A terminal state has no outgoing transitions; the job is finished.
     */
    public boolean isTerminal() {
        return this == COMPLETED || this == DEAD_LETTERED;
    }
}
