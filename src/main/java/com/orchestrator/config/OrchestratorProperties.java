package com.orchestrator.config;

import java.time.Duration;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Typed view of the {@code orchestrator.*} configuration block in application.yml.
 *
 * @param worker     dispatcher worker pool settings
 * @param downstream downstream dispatch settings
 * @param retry      retry/backoff settings
 * @param rateLimit  per-target-service token bucket settings
 */
@ConfigurationProperties(prefix = "orchestrator")
public record OrchestratorProperties(Worker worker, Downstream downstream, Retry retry, RateLimit rateLimit) {

    /**
     * @param enabled    master switch for the worker pool (disable for API-only instances/tests)
     * @param count      number of concurrent worker threads in this process
     * @param popTimeout how long each BLPOP blocks before re-checking the shutdown flag; this is
     *                   the worst-case delay between "stop requested" and the pool actually stopping
     * @param chefOffset presentation-only: offsets this instance's "Chef N" display names so
     *                   multiple worker containers show distinct chefs (instance A: Chef 1..2,
     *                   instance B with offset 2: Chef 3..4). No behavioural meaning.
     */
    public record Worker(boolean enabled, int count, Duration popTimeout, int chefOffset) {
    }

    /**
     * @param defaultUrl where jobs whose targetService is a bare name (not a full URL) are sent;
     *                   the name is appended as a {@code service} query parameter
     */
    public record Downstream(String defaultUrl) {
    }

    /**
     * @param maxAttempts  total dispatch attempts (including the first) before dead-lettering
     * @param baseDelay    backoff after the first failure; doubles per failure (baseDelay * 2^(n-1))
     * @param maxDelay     upper bound on any single backoff delay
     * @param pollInterval how often the scheduler checks the retry set for due jobs; this bounds
     *                     the extra latency added on top of each computed backoff
     */
    public record Retry(int maxAttempts, Duration baseDelay, Duration maxDelay, Duration pollInterval) {
    }

    /**
     * @param defaultLimit bucket applied to any targetService without an explicit entry
     * @param services     per-service overrides, keyed by targetService exactly as submitted
     * @param retryDelay   how long a rate-limited job is deferred before re-queueing; a
     *                     deferral is congestion handling, not a failure — it does not
     *                     consume an attempt
     */
    public record RateLimit(Limit defaultLimit, Map<String, Limit> services, Duration retryDelay) {

        public RateLimit {
            services = services == null ? Map.of() : Map.copyOf(services);
        }

        /**
         * @param capacity     max tokens in the bucket = max burst size
         * @param refillPerSec steady-state tokens added per second = sustained dispatch rate
         */
        public record Limit(int capacity, double refillPerSec) {
        }
    }
}
