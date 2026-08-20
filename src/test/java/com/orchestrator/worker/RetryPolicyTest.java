package com.orchestrator.worker;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.orchestrator.config.OrchestratorProperties;

class RetryPolicyTest {

    private static RetryPolicy policy(int maxAttempts, Duration base, Duration max) {
        return new RetryPolicy(new OrchestratorProperties(
                null, null,
                new OrchestratorProperties.Retry(maxAttempts, base, max, Duration.ofMillis(500)),
                null));
    }

    @Test
    @DisplayName("backoff doubles per failed attempt: 500ms, 1s, 2s, 4s")
    void exponentialGrowth() {
        RetryPolicy p = policy(10, Duration.ofMillis(500), Duration.ofSeconds(30));
        assertThat(p.delayFor(1)).isEqualTo(Duration.ofMillis(500));
        assertThat(p.delayFor(2)).isEqualTo(Duration.ofSeconds(1));
        assertThat(p.delayFor(3)).isEqualTo(Duration.ofSeconds(2));
        assertThat(p.delayFor(4)).isEqualTo(Duration.ofSeconds(4));
    }

    @Test
    @DisplayName("backoff is capped at maxDelay")
    void cappedAtMax() {
        RetryPolicy p = policy(10, Duration.ofMillis(500), Duration.ofSeconds(30));
        assertThat(p.delayFor(7)).isEqualTo(Duration.ofSeconds(30)); // 500ms * 2^6 = 32s -> capped
        assertThat(p.delayFor(20)).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    @DisplayName("absurd attempt counts do not overflow")
    void noOverflowOnHugeAttemptCounts() {
        RetryPolicy p = policy(10, Duration.ofMillis(500), Duration.ofSeconds(30));
        assertThat(p.delayFor(1_000_000)).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    @DisplayName("exhaustion is 'attempts made >= max', not 'greater than'")
    void exhaustionBoundary() {
        RetryPolicy p = policy(3, Duration.ofMillis(100), Duration.ofSeconds(1));
        assertThat(p.isExhausted(2)).isFalse();
        assertThat(p.isExhausted(3)).isTrue();
        assertThat(p.isExhausted(4)).isTrue();
    }
}
