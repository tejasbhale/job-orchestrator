package com.orchestrator.service;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.api.dto.JobResponse;
import com.orchestrator.api.dto.SubmitJobRequest;
import com.orchestrator.domain.Job;
import com.orchestrator.domain.JobState;
import com.orchestrator.metrics.OrchestratorMetrics;
import com.orchestrator.store.JobRepository;

/**
 * Application service for the job lifecycle. In Phase 1 it owns submission (assign an id,
 * stamp timestamps, persist the initial QUEUED job, enqueue it) and lookup. Later phases add
 * the dispatch/retry transitions, which will run through {@code JobStateMachine} here.
 */
@Service
public class JobService {

    private final JobRepository repository;
    private final ObjectMapper objectMapper;
    private final OrchestratorMetrics metrics;
    private final Clock clock;

    public JobService(JobRepository repository, ObjectMapper objectMapper,
                      OrchestratorMetrics metrics, Clock clock) {
        this.repository = repository;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
        this.clock = clock;
    }

    /**
     * Creates a new job in QUEUED, persists it, and pushes it onto the work queue.
     *
     * @return the created job as a response DTO (including its generated id).
     */
    public JobResponse submit(SubmitJobRequest request) {
        String id = UUID.randomUUID().toString();
        Instant now = Instant.now(clock);

        Job job = new Job(
                id,
                request.type(),
                request.payload().toString(),
                request.targetService(),
                JobState.QUEUED,
                0,
                now,
                now,
                null,
                null);

        repository.createAndEnqueue(job);
        metrics.jobEnteredState(JobState.QUEUED);
        return toResponse(job);
    }

    /**
     * @return the job as a response DTO, or empty if no job exists with that id.
     */
    public Optional<JobResponse> find(String id) {
        return repository.findById(id).map(this::toResponse);
    }

    private JobResponse toResponse(Job job) {
        return new JobResponse(
                job.getId(),
                job.getType(),
                job.getState().name(),
                job.getAttempts(),
                parsePayload(job.getPayload()),
                job.getTargetService(),
                job.getCreatedAt().toString(),
                job.getUpdatedAt().toString(),
                job.getFailureReason(),
                job.getAssignedWorker());
    }

    /**
     * Parses the stored payload string back into a JSON node for the response. Falls back to a
     * JSON text node if the stored value is not valid JSON, so a lookup never fails on bad data.
     */
    private JsonNode parsePayload(String payload) {
        if (payload == null || payload.isEmpty()) {
            return objectMapper.nullNode();
        }
        try {
            return objectMapper.readTree(payload);
        } catch (Exception e) {
            return objectMapper.getNodeFactory().textNode(payload);
        }
    }
}
