package com.orchestrator.worker;

/**
 * Outcome of one dispatch attempt. Three-valued, not boolean, because a duplicate rejection is
 * neither a success (the call was refused) nor a failure (the work is already done downstream)
 * — collapsing it into either would mean double-processing or losing completed work.
 *
 * @param outcome what happened
 * @param reason  human-readable detail; recorded on the job for FAILURE, logged otherwise
 */
public record DispatchResult(Outcome outcome, String reason) {

    public enum Outcome {
        /** Downstream accepted and processed the job (2xx). */
        SUCCESS,
        /** Downstream rejected the idempotency key as already seen (409): the original attempt
         *  was accepted — treat the job as done, do not re-dispatch. */
        DUPLICATE,
        /** Downstream failed or was unreachable; eligible for retry. */
        FAILURE
    }

    public static DispatchResult success() {
        return new DispatchResult(Outcome.SUCCESS, null);
    }

    public static DispatchResult duplicate(String reason) {
        return new DispatchResult(Outcome.DUPLICATE, reason);
    }

    public static DispatchResult failure(String reason) {
        return new DispatchResult(Outcome.FAILURE, reason);
    }
}
