package com.orchestrator.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.api.dto.JobResponse;
import com.orchestrator.api.dto.SubmitJobRequest;
import com.orchestrator.domain.JobState;
import com.orchestrator.mock.MockDownstreamController;
import com.orchestrator.service.JobService;
import com.orchestrator.store.JobRepository;
import com.orchestrator.testsupport.TestRedis;

/**
 * Phase 2's acceptance test: 2 concurrent workers against 20 queued jobs, every job processed
 * exactly once.
 *
 * <p>Runs against a real throwaway Redis (see {@link TestRedis}), so it exercises the actual
 * BLPOP contention between workers rather than a mock's imitation of it.
 *
 * <p>"Exactly once" is asserted from three independent angles:
 * <ol>
 *   <li>the downstream's per-job hit counter is exactly 1 for every job (no double dispatch),</li>
 *   <li>every job ends COMPLETED with attempts == 1 (no invisible extra attempts),</li>
 *   <li>the queue is empty afterwards (no job left behind).</li>
 * </ol>
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "orchestrator.worker.enabled=true",
                "orchestrator.worker.count=2",
                "orchestrator.worker.pop-timeout=500ms"
        })
class WorkerExactlyOnceIntegrationTest {

    private static final int JOB_COUNT = 20;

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

    @Test
    void twoWorkersProcessTwentyJobsExactlyOnce() {
        mockDownstream.reset();

        // Submit 20 jobs targeting the in-app mock downstream; a small delay per call forces
        // the two workers to genuinely interleave instead of one draining the queue solo.
        String target = "http://localhost:" + serverPort + "/mock/downstream?mode=success&delayMs=50";
        List<String> jobIds = new ArrayList<>();
        for (int i = 0; i < JOB_COUNT; i++) {
            JobResponse created = jobService.submit(new SubmitJobRequest(
                    "load-test",
                    objectMapper.createObjectNode().put("index", i),
                    target));
            jobIds.add(created.id());
        }

        // Wait for the workers to drain everything.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            for (String id : jobIds) {
                assertThat(jobRepository.findById(id))
                        .as("job %s", id)
                        .hasValueSatisfying(job -> assertThat(job.getState()).isEqualTo(JobState.COMPLETED));
            }
        });

        // Exactly once, from three angles:
        for (String id : jobIds) {
            assertThat(mockDownstream.hitCount(id))
                    .as("downstream hits for job %s", id)
                    .isEqualTo(1);
            assertThat(jobRepository.findById(id))
                    .hasValueSatisfying(job -> assertThat(job.getAttempts())
                            .as("attempts for job %s", id)
                            .isEqualTo(1));
        }
        // ...and nothing left on the queue.
        assertThat(jobRepository.popQueued(Duration.ofMillis(100))).isEmpty();
    }
}
