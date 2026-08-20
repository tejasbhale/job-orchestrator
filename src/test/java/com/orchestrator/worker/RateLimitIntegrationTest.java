package com.orchestrator.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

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
 * Phase 4 acceptance test: 3 concurrent workers dispatching to the same targetService must
 * collectively respect that service's token bucket — the limit is global across workers, not
 * per-worker, because the downstream sees their sum.
 *
 * <p>Config under test: capacity 3, refill 2/s. Token-bucket contract: any window of length T
 * seconds contains at most {@code capacity + refill*T} dispatches, and a large batch takes at
 * least {@code (N - capacity) / refill} seconds end to end.
 *
 * <p>With 13 jobs: at most 5 dispatches in any 1s window, and the run must span >= 5s. Both
 * are asserted from the mock's per-request arrival timestamps (measured at the downstream —
 * the receiving end, which is the perspective the limiter exists to protect).
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "orchestrator.worker.enabled=true",
                "orchestrator.worker.count=3",
                "orchestrator.worker.pop-timeout=250ms",
                "orchestrator.rate-limit.default-limit.capacity=3",
                "orchestrator.rate-limit.default-limit.refill-per-sec=2",
                "orchestrator.rate-limit.retry-delay=200ms",
                "orchestrator.retry.max-attempts=3",
                "orchestrator.retry.base-delay=200ms",
                "orchestrator.retry.max-delay=1s",
                "orchestrator.retry.poll-interval=100ms"
        })
class RateLimitIntegrationTest {

    private static final int JOB_COUNT = 13;
    private static final int CAPACITY = 3;
    private static final int REFILL_PER_SEC = 2;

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

    @Test
    @DisplayName("3 workers, one service: combined dispatch rate never exceeds the bucket (burst 3, then 2/s)")
    void combinedDispatchRateAcrossWorkersRespectsTheBucket() {
        // One shared targetService => one shared bucket. mode=success, no artificial delay:
        // the only thing pacing the workers is the rate limiter.
        String target = "http://localhost:" + serverPort + "/mock/downstream?mode=success";
        List<String> jobIds = new ArrayList<>();
        for (int i = 0; i < JOB_COUNT; i++) {
            jobIds.add(jobService.submit(new SubmitJobRequest(
                    "ratelimit-test", objectMapper.createObjectNode().put("index", i), target)).id());
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            for (String id : jobIds) {
                assertThat(jobRepository.findById(id))
                        .as("job %s", id)
                        .hasValueSatisfying(job -> assertThat(job.getState()).isEqualTo(JobState.COMPLETED));
            }
        });

        List<Instant> times = mockDownstream.requestTimes().stream().sorted().toList();
        assertThat(times).hasSize(JOB_COUNT); // every job reached the downstream exactly once

        // 1. Sliding-window bound: any 1s window holds at most capacity + refill*1 dispatches.
        //    +1 slack because timestamps are recorded at mock ingress, a few ms after the token
        //    grant — jitter can nudge a boundary grant into a window it didn't belong to.
        int windowBound = CAPACITY + REFILL_PER_SEC + 1;
        for (Instant windowStart : times) {
            Instant windowEnd = windowStart.plusMillis(1000);
            long inWindow = times.stream()
                    .filter(t -> !t.isBefore(windowStart) && t.isBefore(windowEnd))
                    .count();
            assertThat(inWindow)
                    .as("dispatches within 1s window starting at %s", windowStart)
                    .isLessThanOrEqualTo(windowBound);
        }

        // 2. Aggregate bound: 13 jobs against burst 3 + 2/s must take >= (13-3)/2 = 5s.
        //    (4.5s asserted: 500ms tolerance for measurement jitter at the boundaries.)
        Duration span = Duration.between(times.get(0), times.get(times.size() - 1));
        assertThat(span)
                .as("time from first to last dispatch")
                .isGreaterThanOrEqualTo(Duration.ofMillis(4_500));

        // 3. Deferrals must not have consumed attempts: every job dispatched exactly once,
        //    however many times it was rate-limited and re-queued before that dispatch.
        for (String id : jobIds) {
            assertThat(jobRepository.findById(id))
                    .hasValueSatisfying(job -> {
                        assertThat(job.getAttempts()).as("attempts for %s", id).isEqualTo(1);
                        assertThat(job.getFailureReason()).as("failureReason for %s", id).isNull();
                    });
            assertThat(mockDownstream.processedCount(id)).as("processed for %s", id).isEqualTo(1);
        }
    }
}
