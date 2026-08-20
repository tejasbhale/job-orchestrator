package com.orchestrator.api.dto;

import com.fasterxml.jackson.databind.JsonNode;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * Request body for POST /jobs.
 *
 * @param type          logical job type (e.g. "send-email"); routing/handler selection hint.
 * @param payload       arbitrary structured JSON handed to the downstream service verbatim.
 * @param targetService identifier of the downstream service this job dispatches to.
 */
public record SubmitJobRequest(
        @NotBlank(message = "type must not be blank") String type,
        @NotNull(message = "payload is required") JsonNode payload,
        @NotBlank(message = "targetService must not be blank") String targetService) {
}
