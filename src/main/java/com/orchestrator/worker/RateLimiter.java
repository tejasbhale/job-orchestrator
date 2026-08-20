package com.orchestrator.worker;

import java.time.Duration;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.dao.DataAccessException;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;

import com.orchestrator.config.OrchestratorProperties;

/**
 * Redis-backed token bucket, one bucket per targetService, shared by every worker thread in
 * every orchestrator process — the limit is global, not per-worker, because it exists to
 * protect the downstream, and the downstream sees the sum of all workers.
 *
 * <p>The check-and-take runs as a Lua script ({@code scripts/rate_limiter.lua}) so it is
 * atomic: no two workers can spend the same token. See the script for the full reasoning.
 */
@Component
public class RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RateLimiter.class);

    private final StringRedisTemplate redis;
    private final OrchestratorProperties.RateLimit config;
    private final DefaultRedisScript<Long> script;

    public RateLimiter(StringRedisTemplate redis, OrchestratorProperties properties) {
        this.redis = redis;
        this.config = properties.rateLimit();
        this.script = new DefaultRedisScript<>();
        this.script.setScriptSource(new ResourceScriptSource(new ClassPathResource("scripts/rate_limiter.lua")));
        this.script.setResultType(Long.class);
    }

    /**
     * Attempts to take one token from the target service's bucket.
     *
     * <p>Fails closed: if the script cannot run, dispatching is denied rather than allowed —
     * the limiter's job is protecting the downstream, and a deferred job is retried anyway.
     *
     * @return true if the dispatch may proceed now, false if it should be deferred
     */
    public boolean tryAcquire(String targetService) {
        OrchestratorProperties.RateLimit.Limit limit =
                config.services().getOrDefault(targetService, config.defaultLimit());
        try {
            Long allowed = redis.execute(
                    script,
                    List.of("ratelimit:" + targetService),
                    String.valueOf(limit.capacity()),
                    String.valueOf(limit.refillPerSec()));
            return allowed != null && allowed == 1;
        } catch (DataAccessException e) {
            log.error("Rate limiter script failed for {} (failing closed, job will be deferred): {}",
                    targetService, e.getMessage());
            return false;
        }
    }

    /** How long a denied job is parked before its next try. */
    public Duration retryDelay() {
        return config.retryDelay();
    }
}
