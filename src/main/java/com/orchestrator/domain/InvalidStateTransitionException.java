package com.orchestrator.domain;

/**
 * Thrown when a caller attempts a job state transition that the state machine forbids
 * (e.g. COMPLETED -> RUNNING). This represents a programming/logic error or a race in the
 * dispatch pipeline, not a user input error.
 */
public class InvalidStateTransitionException extends RuntimeException {

    private final JobState from;
    private final JobState to;

    public InvalidStateTransitionException(JobState from, JobState to) {
        super("Illegal job state transition: " + from + " -> " + to);
        this.from = from;
        this.to = to;
    }

    public JobState getFrom() {
        return from;
    }

    public JobState getTo() {
        return to;
    }
}
