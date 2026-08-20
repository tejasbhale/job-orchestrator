package com.orchestrator.metrics;

import java.util.EnumMap;
import java.util.concurrent.TimeUnit;

import org.springframework.stereotype.Component;

import com.orchestrator.domain.JobState;
import com.orchestrator.store.JobRepository;
import com.orchestrator.worker.DispatchResult;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * The single home for every metric this engine emits. Components call the intent-named
 * methods below; nothing else in the codebase touches the MeterRegistry, so the full metric
 * surface is readable in one file.
 *
 * <p>Exposed (Prometheus names after Micrometer's translation):
 * <ul>
 *   <li>{@code orchestrator_jobs_transitions_total{state}} — counter: times a job entered
 *       each state. "Jobs currently in state X" for terminal states is the counter itself;
 *       in-flight states are entry counts (a job entering RUNNING twice counts twice —
 *       that's dispatch activity, which is the operationally interesting number).</li>
 *   <li>{@code orchestrator_jobs_retries_total} — counter: retries scheduled after real
 *       dispatch failures (rate-limit deferrals deliberately excluded).</li>
 *   <li>{@code orchestrator_ratelimit_rejections_total} — counter: dispatches deferred
 *       because the target's token bucket was empty.</li>
 *   <li>{@code orchestrator_dispatch_latency_seconds{outcome}} — timer with full histogram
 *       buckets, so Grafana can compute p50/p95/p99 via {@code histogram_quantile}.</li>
 *   <li>{@code orchestrator_queue_depth} / {@code orchestrator_retry_pending} — gauges read
 *       live from Redis (LLEN / ZCARD, both O(1)) at scrape time.</li>
 * </ul>
 *
 * <p>Deliberately NOT tagged by targetService: targets can be full URLs (with query params),
 * which would make label cardinality unbounded — the classic way to blow up a Prometheus.
 */
@Component
public class OrchestratorMetrics {

    private final EnumMap<JobState, Counter> transitions = new EnumMap<>(JobState.class);
    private final EnumMap<DispatchResult.Outcome, Timer> dispatchTimers =
            new EnumMap<>(DispatchResult.Outcome.class);
    private final Counter retriesScheduled;
    private final Counter rateLimitRejections;

    public OrchestratorMetrics(MeterRegistry registry, JobRepository repository) {
        for (JobState state : JobState.values()) {
            transitions.put(state, Counter.builder("orchestrator.jobs.transitions")
                    .tag("state", state.name())
                    .description("Times a job has entered this state")
                    .register(registry));
        }
        for (DispatchResult.Outcome outcome : DispatchResult.Outcome.values()) {
            dispatchTimers.put(outcome, Timer.builder("orchestrator.dispatch.latency")
                    .tag("outcome", outcome.name().toLowerCase())
                    .description("Downstream dispatch round-trip latency")
                    .publishPercentileHistogram()
                    .register(registry));
        }
        retriesScheduled = Counter.builder("orchestrator.jobs.retries")
                .description("Retries scheduled after failed dispatches (rate-limit deferrals excluded)")
                .register(registry);
        rateLimitRejections = Counter.builder("orchestrator.ratelimit.rejections")
                .description("Dispatches deferred because the target service's token bucket was empty")
                .register(registry);

        Gauge.builder("orchestrator.queue.depth", repository, r -> r.queueDepth())
                .description("Jobs currently waiting on the main work queue")
                .register(registry);
        Gauge.builder("orchestrator.retry.pending", repository, r -> r.retryPendingCount())
                .description("Jobs parked in the retry delay set, waiting for backoff to elapse")
                .register(registry);
    }

    public void jobEnteredState(JobState state) {
        transitions.get(state).increment();
    }

    public void retryScheduled() {
        retriesScheduled.increment();
    }

    public void rateLimitRejected() {
        rateLimitRejections.increment();
    }

    public void recordDispatch(DispatchResult.Outcome outcome, long nanos) {
        dispatchTimers.get(outcome).record(nanos, TimeUnit.NANOSECONDS);
    }
}
