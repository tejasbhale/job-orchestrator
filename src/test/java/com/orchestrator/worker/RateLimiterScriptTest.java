package com.orchestrator.worker;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.orchestrator.config.OrchestratorProperties;
import com.orchestrator.testsupport.TestRedis;

/**
 * Behaviour of the token-bucket Lua script itself, exercised through {@link RateLimiter}
 * against a real Redis — no Spring context, no workers: just the script's contract.
 */
class RateLimiterScriptTest {

    private static TestRedis redis;
    private static LettuceConnectionFactory connectionFactory;
    private static StringRedisTemplate template;

    @BeforeAll
    static void setUp() {
        redis = TestRedis.startOrSkip();
        connectionFactory = new LettuceConnectionFactory("localhost", redis.port());
        connectionFactory.afterPropertiesSet();
        template = new StringRedisTemplate(connectionFactory);
        template.afterPropertiesSet();
    }

    @AfterAll
    static void tearDown() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
    }

    private static RateLimiter limiter(int capacity, double refillPerSec,
                                       Map<String, OrchestratorProperties.RateLimit.Limit> services) {
        var rateLimit = new OrchestratorProperties.RateLimit(
                new OrchestratorProperties.RateLimit.Limit(capacity, refillPerSec),
                services,
                Duration.ofMillis(200));
        return new RateLimiter(template, new OrchestratorProperties(null, null, null, rateLimit));
    }

    @Test
    @DisplayName("a fresh bucket allows exactly `capacity` immediate takes, then denies")
    void burstBoundedByCapacity() {
        RateLimiter l = limiter(5, 0.5, Map.of()); // slow refill so the test window stays clean
        String service = "burst-svc-" + System.nanoTime();

        for (int i = 0; i < 5; i++) {
            assertThat(l.tryAcquire(service)).as("take %d of 5", i + 1).isTrue();
        }
        assertThat(l.tryAcquire(service)).as("take 6 (bucket empty)").isFalse();
        assertThat(l.tryAcquire(service)).as("take 7 (still empty)").isFalse();
    }

    @Test
    @DisplayName("tokens refill over time and are capped at capacity")
    void refillsOverTimeUpToCapacity() throws InterruptedException {
        RateLimiter l = limiter(2, 20, Map.of()); // fast refill: full again after 100ms
        String service = "refill-svc-" + System.nanoTime();

        assertThat(l.tryAcquire(service)).isTrue();
        assertThat(l.tryAcquire(service)).isTrue();
        assertThat(l.tryAcquire(service)).as("drained").isFalse();

        Thread.sleep(300); // 20/s * 0.3s = 6 tokens accrued, but capped at capacity 2

        assertThat(l.tryAcquire(service)).isTrue();
        assertThat(l.tryAcquire(service)).isTrue();
        assertThat(l.tryAcquire(service)).as("cap respected: only 2 despite 300ms wait").isFalse();
    }

    @Test
    @DisplayName("per-service overrides apply, and buckets are independent per targetService")
    void perServiceOverridesAndIsolation() {
        String strict = "strict-svc-" + System.nanoTime();
        RateLimiter l = limiter(5, 0.5,
                Map.of(strict, new OrchestratorProperties.RateLimit.Limit(1, 0.5)));
        String other = "other-svc-" + System.nanoTime();

        // strict service: capacity 1 from its override
        assertThat(l.tryAcquire(strict)).isTrue();
        assertThat(l.tryAcquire(strict)).isFalse();

        // an unrelated service is untouched by strict's empty bucket, and gets the default 5
        for (int i = 0; i < 5; i++) {
            assertThat(l.tryAcquire(other)).as("other take %d", i + 1).isTrue();
        }
        assertThat(l.tryAcquire(other)).isFalse();
    }
}
