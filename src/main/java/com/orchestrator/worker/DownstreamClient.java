package com.orchestrator.worker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;
import org.springframework.web.util.UriComponentsBuilder;

import com.orchestrator.config.OrchestratorProperties;
import com.orchestrator.domain.Job;

/**
 * Dispatches a job to its downstream service over HTTP.
 *
 * <p>Target resolution: if {@code targetService} is a full URL (http/https) it is called
 * directly — this is what lets a job carry mock parameters like {@code ?mode=fail&delayMs=500}.
 * A bare name (e.g. "email-svc") is routed to the configured default downstream URL with the
 * name attached as a {@code service} query parameter, keeping Phase 1-style submissions working.
 * A later phase can replace this with a real service registry without touching the workers.
 *
 * <p>Idempotency: every dispatch carries the job id as {@code X-Idempotency-Key}. Because the
 * key is the job id, an original call and any retry of the same job present the same key, so a
 * downstream that deduplicates can detect the retry of a call whose response was lost — the
 * classic "committed but looked failed" race. A 409 from downstream maps to
 * {@link DispatchResult.Outcome#DUPLICATE}.
 */
@Component
public class DownstreamClient {

    private static final Logger log = LoggerFactory.getLogger(DownstreamClient.class);

    private final RestClient restClient;
    private final OrchestratorProperties properties;

    public DownstreamClient(RestClient downstreamRestClient, OrchestratorProperties properties) {
        this.restClient = downstreamRestClient;
        this.properties = properties;
    }

    /**
     * POSTs the job's payload to its resolved target.
     *
     * <p>All outcomes — including timeouts and connection failures — are return values, never
     * exceptions: a broken downstream must not kill the worker loop.
     */
    public DispatchResult dispatch(Job job) {
        String url = resolveUrl(job.getTargetService());
        try {
            restClient.post()
                    .uri(url)
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("X-Job-Id", job.getId())
                    .header("X-Job-Type", job.getType())
                    .header("X-Idempotency-Key", job.getId())
                    .body(job.getPayload() == null ? "{}" : job.getPayload())
                    .retrieve()
                    .toBodilessEntity();
            return DispatchResult.success();
        } catch (RestClientResponseException e) {
            if (e.getStatusCode().value() == 409) {
                log.info("Downstream reported duplicate idempotency key for job {} (original attempt was accepted)",
                        job.getId());
                return DispatchResult.duplicate("downstream rejected duplicate idempotency key (HTTP 409)");
            }
            log.warn("Dispatch failed for job {} -> {}: HTTP {}", job.getId(), url, e.getStatusCode().value());
            return DispatchResult.failure("HTTP " + e.getStatusCode().value() + " from downstream");
        } catch (ResourceAccessException e) {
            log.warn("Dispatch failed for job {} -> {}: {}", job.getId(), url, e.getMessage());
            return DispatchResult.failure("downstream unreachable or timed out: " + rootMessage(e));
        } catch (RestClientException e) {
            log.warn("Dispatch failed for job {} -> {}: {}", job.getId(), url, e.getMessage());
            return DispatchResult.failure("dispatch error: " + rootMessage(e));
        }
    }

    private static String rootMessage(Exception e) {
        Throwable t = e;
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t.getMessage();
    }

    private String resolveUrl(String targetService) {
        if (targetService != null
                && (targetService.startsWith("http://") || targetService.startsWith("https://"))) {
            return targetService;
        }
        return UriComponentsBuilder.fromUriString(properties.downstream().defaultUrl())
                .queryParam("service", targetService == null ? "" : targetService)
                .build()
                .toUriString();
    }
}
