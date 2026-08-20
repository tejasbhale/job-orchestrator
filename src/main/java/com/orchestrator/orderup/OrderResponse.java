package com.orchestrator.orderup;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.api.dto.JobResponse;
import com.orchestrator.domain.Job;
import com.orchestrator.domain.JobState;

/**
 * "Order Up!" view of a job: same data as {@link JobResponse}, kitchen vocabulary.
 * Pure presentation mapping — the technical /jobs API is untouched and remains canonical.
 *
 * @param orderId        the job id
 * @param dish           the job type
 * @param status         kitchen label: Queued / Cooking / Remaking / Done / Sent Back to Kitchen
 * @param state          the technical state name, for anyone scripting against this API
 * @param chef           which worker last claimed the order (null until first claimed)
 * @param attempts       dispatch attempts so far
 * @param heldAtCapacity true when the order is Remaking purely because the rate limiter held
 *                       it back (parked with no failure recorded) — "kitchen's at capacity"
 * @param sentBackReason why the last attempt failed (null when none / resolved)
 */
public record OrderResponse(
        String orderId,
        String dish,
        String status,
        String state,
        String chef,
        int attempts,
        boolean heldAtCapacity,
        String sentBackReason,
        JsonNode payload,
        String createdAt,
        String updatedAt) {

    static OrderResponse from(JobResponse job) {
        boolean retrying = JobState.RETRYING.name().equals(job.state());
        return new OrderResponse(
                job.id(),
                job.type(),
                kitchenLabel(job.state()),
                job.state(),
                job.assignedWorker(),
                job.attempts(),
                // A failure-retry always carries its reason; a rate-limit deferral never does.
                retrying && job.failureReason() == null,
                job.failureReason(),
                job.payload(),
                job.createdAt(),
                job.updatedAt());
    }

    /** Maps straight from the domain object (used by the listing endpoint). */
    static OrderResponse from(Job job, ObjectMapper objectMapper) {
        boolean retrying = job.getState() == JobState.RETRYING;
        return new OrderResponse(
                job.getId(),
                job.getType(),
                kitchenLabel(job.getState().name()),
                job.getState().name(),
                job.getAssignedWorker(),
                job.getAttempts(),
                retrying && job.getFailureReason() == null,
                job.getFailureReason(),
                parsePayload(job.getPayload(), objectMapper),
                job.getCreatedAt().toString(),
                job.getUpdatedAt().toString());
    }

    private static JsonNode parsePayload(String payload, ObjectMapper objectMapper) {
        if (payload == null || payload.isEmpty()) {
            return objectMapper.nullNode();
        }
        try {
            return objectMapper.readTree(payload);
        } catch (Exception e) {
            return objectMapper.getNodeFactory().textNode(payload);
        }
    }

    static String kitchenLabel(String state) {
        return switch (JobState.valueOf(state)) {
            case QUEUED -> "Queued";
            case RUNNING -> "Cooking";
            case RETRYING -> "Remaking";
            case COMPLETED -> "Done";
            case DEAD_LETTERED -> "Sent Back to Kitchen";
        };
    }
}
