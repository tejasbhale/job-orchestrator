package com.orchestrator.worker;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import com.orchestrator.config.OrchestratorProperties;
import com.orchestrator.store.JobRepository;

/**
 * Periodically moves due retries from the {@code jobs:retry} sorted set back onto the work
 * queue, where a worker will pick them up like any other job.
 *
 * <p>Workers never sleep out a backoff themselves — that would pin a worker thread per
 * retrying job. Parking retries in Redis keeps workers fully available and makes pending
 * retries visible ({@code ZRANGE jobs:retry 0 -1 WITHSCORES}) and durable across restarts.
 *
 * <p>Scheduled programmatically (not {@code @Scheduled}) so the poll interval comes straight
 * from the typed {@link OrchestratorProperties} Duration — no annotation string parsing — and
 * lifecycle matches the worker pool: starts with the context, stops before teardown.
 *
 * <p>Runs in every orchestrator process; concurrent promotion is safe (see
 * {@link JobRepository#promoteDueRetries}). The poll interval adds up to one interval of
 * latency on top of each computed backoff — acceptable slack for a retry.
 */
@Component
public class RetryScheduler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    /** Per poll, not per second; keeps one poll bounded if a huge backlog comes due at once. */
    private static final int MAX_BATCH = 100;

    private final JobRepository repository;
    private final Duration pollInterval;
    private final Clock clock;

    private ScheduledExecutorService executor;

    public RetryScheduler(JobRepository repository, OrchestratorProperties properties, Clock clock) {
        this.repository = repository;
        this.pollInterval = properties.retry().pollInterval();
        this.clock = clock;
    }

    @Override
    public void start() {
        executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "retry-scheduler");
            t.setDaemon(true);
            return t;
        });
        executor.scheduleWithFixedDelay(
                this::promoteDueRetries, pollInterval.toMillis(), pollInterval.toMillis(), TimeUnit.MILLISECONDS);
        log.info("Retry scheduler started (poll interval {})", pollInterval);
    }

    void promoteDueRetries() {
        try {
            int promoted = repository.promoteDueRetries(Instant.now(clock), MAX_BATCH);
            if (promoted > 0) {
                log.info("Promoted {} due retry job(s) onto the work queue", promoted);
            }
        } catch (Exception e) {
            // Same philosophy as the worker loop: a Redis blip must not kill the scheduler.
            log.error("Retry promotion failed: {}", e.getMessage());
        }
    }

    @Override
    public void stop() {
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
        log.info("Retry scheduler stopped");
    }

    @Override
    public boolean isRunning() {
        return executor != null;
    }
}
