package com.orchestrator.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.api.dto.SubmitJobRequest;
import com.orchestrator.domain.JobState;
import com.orchestrator.mock.MockDownstreamController;
import com.orchestrator.service.JobService;
import com.orchestrator.store.JobRepository;
import com.orchestrator.testsupport.TestRedis;

/**
 * Phase 3 acceptance tests, against a real throwaway Redis and the real scheduler:
 *
 * <ol>
 *   <li><b>Retry then dead-letter</b>: a cleanly-failing downstream is retried with backoff
 *       until max attempts, then the job is DEAD_LETTERED with the failure reason recorded.</li>
 *   <li><b>The idempotency race</b>: the downstream commits the work but its response is lost
 *       (mock mode {@code commit-fail}). The retry presents the same idempotency key (the job
 *       id), is rejected as a duplicate (409), and the orchestrator resolves the job COMPLETED
 *       — the work ran exactly once and the job was not lost to the dead-letter queue.</li>
 * </ol>
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "orchestrator.worker.enabled=true",
                "orchestrator.worker.count=2",
                "orchestrator.worker.pop-timeout=250ms",
                "orchestrator.retry.max-attempts=3",
                "orchestrator.retry.base-delay=200ms",
                "orchestrator.retry.max-delay=1s",
                "orchestrator.retry.poll-interval=100ms"
        })
class RetryAndIdempotencyIntegrationTest {

    private static TestRedis redis;

    @Autowired
    private JobService jobService;
    @Autowired
    private JobRepository jobRepository;
    @Autowired
    private MockDownstreamController mockDownstream;
    @Autowired
    private ObjectMapper objectMapper;

    @LocalServerPort
    private int serverPort;

    @BeforeAll
    static void startRedis() {
        redis = TestRedis.startOrSkip();
    }

    @AfterAll
    static void stopRedis() {
        if (redis != null) {
            redis.stop();
        }
    }

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.port", () -> redis.port());
    }

    @BeforeEach
    void resetMock() {
        mockDownstream.reset();
    }

    private String submit(String mode) {
        String target = "http://localhost:" + serverPort + "/mock/downstream?mode=" + mode;
        return jobService.submit(new SubmitJobRequest(
                "retry-test", objectMapper.createObjectNode().put("k", "v"), target)).id();
    }

    @Test
    @DisplayName("cleanly failing downstream: RETRYING with backoff, DEAD_LETTERED after max attempts, reason recorded")
    void retriesThenDeadLettersAfterMaxAttempts() {
        String jobId = submit("fail");

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(jobRepository.findById(jobId))
                        .hasValueSatisfying(job ->
                                assertThat(job.getState()).isEqualTo(JobState.DEAD_LETTERED)));

        var job = jobRepository.findById(jobId).orElseThrow();
        assertThat(job.getAttempts()).isEqualTo(3);                      // exactly max-attempts
        assertThat(job.getFailureReason()).contains("HTTP 500");         // what killed it, recorded
        assertThat(mockDownstream.hitCount(jobId)).isEqualTo(3);         // one HTTP call per attempt
        assertThat(mockDownstream.processedCount(jobId)).isZero();       // clean failures commit nothing
    }

    @Test
    @DisplayName("idempotency race: downstream committed but response lost -> retry gets 409 -> COMPLETED, work ran exactly once")
    void duplicateRejectionResolvesJobWithoutDoubleProcessingOrLoss() {
        String jobId = submit("commit-fail");

        // Attempt 1: mock commits the work, registers the idempotency key (= job id), then
        // returns 500 — from the orchestrator's view, a failure. It schedules a retry.
        // Attempt 2: same idempotency key -> mock answers 409 duplicate -> orchestrator
        // resolves the job COMPLETED instead of re-processing or dead-lettering it.
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(jobRepository.findById(jobId))
                        .hasValueSatisfying(job ->
                                assertThat(job.getState()).isEqualTo(JobState.COMPLETED)));

        var job = jobRepository.findById(jobId).orElseThrow();
        assertThat(job.getAttempts()).isEqualTo(2);                      // original + one retry
        assertThat(job.getFailureReason()).isNull();                     // resolved: stale reason cleared
        assertThat(mockDownstream.processedCount(jobId)).isEqualTo(1);   // the work ran EXACTLY once
        assertThat(mockDownstream.hitCount(jobId)).isEqualTo(2);         // two calls: commit-fail + 409
        // ...and the job is nowhere in the pipeline anymore:
        assertThat(jobRepository.popQueued(Duration.ofMillis(100))).isEmpty();
    }
}
