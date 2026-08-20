package com.orchestrator.api.dto;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Response body describing the current state of a job (GET /jobs/{id} and POST /jobs).
 */
public record JobResponse(
        String id,
        String type,
        String state,
        int attempts,
        JsonNode payload,
        String targetService,
        String createdAt,
        String updatedAt,
        String failureReason,
        String assignedWorker) {
}
