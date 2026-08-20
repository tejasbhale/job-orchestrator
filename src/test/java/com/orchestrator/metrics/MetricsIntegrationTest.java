package com.orchestrator.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.api.dto.SubmitJobRequest;
import com.orchestrator.domain.JobState;
import com.orchestrator.service.JobService;
import com.orchestrator.store.JobRepository;
import com.orchestrator.testsupport.TestRedis;

import io.micrometer.core.instrument.MeterRegistry;

/**
 * Proves the metrics wiring end-to-end: drive real jobs through the happy path and the
 * retry-to-dead-letter path, then assert (a) the registry counted what happened and (b) the
 * numbers actually appear on the Prometheus scrape endpoint — the exact surface Prometheus
 * will consume.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "orchestrator.worker.enabled=true",
                "orchestrator.worker.count=2",
                "orchestrator.worker.pop-timeout=250ms",
                "orchestrator.retry.max-attempts=2",
                "orchestrator.retry.base-delay=100ms",
                "orchestrator.retry.max-delay=500ms",
                "orchestrator.retry.poll-interval=100ms"
        })
// Spring Boot Test disables metrics exporters by default (tests get a no-op registry and no
// /actuator/prometheus). This test's whole point is the real scrape surface, so re-enable it.
@AutoConfigureObservability
class MetricsIntegrationTest {

    private static TestRedis redis;

    @Autowired
    private JobService jobService;
    @Autowired
    private JobRepository jobRepository;
    @Autowired
    private MeterRegistry registry;
    @Autowired
    private TestRestTemplate rest;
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

    private String submit(String mode) {
        String target = "http://localhost:" + serverPort + "/mock/downstream?mode=" + mode;
        return jobService.submit(new SubmitJobRequest(
                "metrics-test", objectMapper.createObjectNode(), target)).id();
    }

    @Test
    void everyPipelinePathIsCountedAndScrapable() {
        String okJob = submit("success");
        String doomedJob = submit("fail");

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(jobRepository.findById(okJob))
                    .hasValueSatisfying(j -> assertThat(j.getState()).isEqualTo(JobState.COMPLETED));
            assertThat(jobRepository.findById(doomedJob))
                    .hasValueSatisfying(j -> assertThat(j.getState()).isEqualTo(JobState.DEAD_LETTERED));
        });

        // (a) The registry counted every path. >= not == : counters are app-lifetime, and other
        // activity in this context (or a retried test) may have added to them.
        assertThat(counter("orchestrator.jobs.transitions", "state", "QUEUED")).isGreaterThanOrEqualTo(2);
        assertThat(counter("orchestrator.jobs.transitions", "state", "RUNNING")).isGreaterThanOrEqualTo(3);
        assertThat(counter("orchestrator.jobs.transitions", "state", "COMPLETED")).isGreaterThanOrEqualTo(1);
        assertThat(counter("orchestrator.jobs.transitions", "state", "RETRYING")).isGreaterThanOrEqualTo(1);
        assertThat(counter("orchestrator.jobs.transitions", "state", "DEAD_LETTERED")).isGreaterThanOrEqualTo(1);
        assertThat(counter("orchestrator.jobs.retries")).isGreaterThanOrEqualTo(1);

        // Dispatch latency observed for both outcomes seen in this test.
        assertThat(registry.get("orchestrator.dispatch.latency").tag("outcome", "success").timer().count())
                .isGreaterThanOrEqualTo(1);
        assertThat(registry.get("orchestrator.dispatch.latency").tag("outcome", "failure").timer().count())
                .isGreaterThanOrEqualTo(2); // the doomed job's 2 attempts

        // Gauges are registered and answer with live Redis numbers (0 now: pipeline drained).
        assertThat(registry.get("orchestrator.queue.depth").gauge().value()).isZero();
        assertThat(registry.get("orchestrator.retry.pending").gauge().value()).isZero();

        // (b) It all reaches the Prometheus scrape surface.
        String scrape = rest.getForObject("/actuator/prometheus", String.class);
        assertThat(scrape)
                .contains("orchestrator_jobs_transitions_total{")
                .contains("state=\"COMPLETED\"")
                .contains("state=\"DEAD_LETTERED\"")
                .contains("orchestrator_jobs_retries_total")
                .contains("orchestrator_ratelimit_rejections_total")
                .contains("orchestrator_dispatch_latency_seconds_bucket") // histogram buckets for percentiles
                .contains("orchestrator_queue_depth")
                .contains("orchestrator_retry_pending");
    }

    private double counter(String name, String... tags) {
        var search = registry.get(name);
        for (int i = 0; i < tags.length; i += 2) {
            search = search.tag(tags[i], tags[i + 1]);
        }
        return search.counter().count();
    }
}
