package com.orchestrator.worker;

import java.time.Duration;

import org.springframework.stereotype.Component;

import com.orchestrator.config.OrchestratorProperties;

/**
 * Pure retry arithmetic: whether a job has attempts left, and how long to back off.
 *
 * <p>Backoff is exponential — {@code baseDelay * 2^(failedAttempts-1)}, capped at
 * {@code maxDelay}. With the defaults (500ms base, 30s cap): 500ms, 1s, 2s, 4s, ...
 *
 * <p>Deliberately no jitter at this scale: deterministic delays keep tests and log forensics
 * simple. At a fleet scale where synchronized retries could stampede a recovering downstream,
 * add full jitter here — this class is the single place that decides delays.
 */
@Component
public class RetryPolicy {

    private final OrchestratorProperties.Retry retry;

    public RetryPolicy(OrchestratorProperties properties) {
        this.retry = properties.retry();
    }

    /** @return true when {@code attemptsMade} has reached the configured maximum. */
    public boolean isExhausted(int attemptsMade) {
        return attemptsMade >= retry.maxAttempts();
    }

    public int maxAttempts() {
        return retry.maxAttempts();
    }

    /**
     * @param failedAttempts how many attempts have failed so far (>= 1)
     * @return how long to wait before the next attempt
     */
    public Duration delayFor(int failedAttempts) {
        int exponent = Math.max(0, Math.min(failedAttempts - 1, 30)); // clamp: no long overflow
        Duration delay = retry.baseDelay().multipliedBy(1L << exponent);
        return delay.compareTo(retry.maxDelay()) > 0 ? retry.maxDelay() : delay;
    }
}
