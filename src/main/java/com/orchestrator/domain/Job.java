package com.orchestrator.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * In-memory representation of a job. This mirrors the fields persisted in the Redis hash
 * ({@code job:{id}}): state, attempts, payload, targetService, createdAt, updatedAt, plus the
 * identifying {@code id} and {@code type}.
 */
public class Job {

    private final String id;
    private final String type;
    private final String payload;
    private final String targetService;
    private JobState state;
    private int attempts;
    private final Instant createdAt;
    private Instant updatedAt;
    /** Why the most recent attempt failed; null when none has, cleared on success. */
    private String failureReason;
    /** Which worker last claimed this job for dispatch; null until first claimed.
     *  Purely informational (presentation/observability) — no logic reads it. */
    private String assignedWorker;

    public Job(String id,
               String type,
               String payload,
               String targetService,
               JobState state,
               int attempts,
               Instant createdAt,
               Instant updatedAt,
               String failureReason,
               String assignedWorker) {
        this.id = id;
        this.type = type;
        this.payload = payload;
        this.targetService = targetService;
        this.state = state;
        this.attempts = attempts;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
        this.failureReason = failureReason;
        this.assignedWorker = assignedWorker;
    }

    public String getId() {
        return id;
    }

    public String getType() {
        return type;
    }

    public String getPayload() {
        return payload;
    }

    public String getTargetService() {
        return targetService;
    }

    public JobState getState() {
        return state;
    }

    public void setState(JobState state) {
        this.state = state;
    }

    public int getAttempts() {
        return attempts;
    }

    public void setAttempts(int attempts) {
        this.attempts = attempts;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public void setFailureReason(String failureReason) {
        this.failureReason = failureReason;
    }

    public String getAssignedWorker() {
        return assignedWorker;
    }

    public void setAssignedWorker(String assignedWorker) {
        this.assignedWorker = assignedWorker;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Job job)) {
            return false;
        }
        return Objects.equals(id, job.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }
}
