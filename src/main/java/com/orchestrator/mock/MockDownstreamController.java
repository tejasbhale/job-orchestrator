package com.orchestrator.mock;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * A controllable stand-in for a real downstream service, so failure modes can be provoked on
 * demand instead of hoped for. Behaviour is chosen per-request via query parameters:
 *
 * <pre>
 *   POST /mock/downstream                        -> 200 (work processed)
 *   POST /mock/downstream?mode=fail              -> 500, work NOT committed (clean rejection —
 *                                                   a retry is legitimately a fresh attempt)
 *   POST /mock/downstream?mode=commit-fail       -> work IS committed, then 500 — simulates
 *                                                   "downstream did the work but the response
 *                                                   was lost", the race idempotency keys exist for
 *   POST /mock/downstream?delayMs=2000           -> 200 after a 2s delay (combinable with mode)
 * </pre>
 *
 * <p>Idempotency: any request whose {@code X-Idempotency-Key} matches a key already
 * <i>committed</i> within the last {@code idemWindowMs} (default 10s) is rejected with
 * {@code 409 Conflict} before any work happens — exactly how a deduplicating downstream
 * answers the retry of a call it has already accepted.
 *
 * <p>Two counters, deliberately distinct: <b>requests</b> (every HTTP call per job, including
 * 409 rejections) and <b>processed</b> (times the work was actually committed). "No
 * double-processing" is an assertion about {@code processed}, not about requests.
 */
@RestController
@RequestMapping("/mock/downstream")
public class MockDownstreamController {

    /** Upper bound on requested delay so a typo can't pin a server thread for minutes. */
    private static final long MAX_DELAY_MS = 30_000;
    private static final long DEFAULT_IDEMPOTENCY_WINDOW_MS = 10_000;

    private final ConcurrentHashMap<String, AtomicInteger> requestsByJobId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> processedByJobId = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Instant> committedKeys = new ConcurrentHashMap<>();
    /** Arrival time of every request, in order — ground truth for rate-limit assertions. */
    private final CopyOnWriteArrayList<Instant> requestTimes = new CopyOnWriteArrayList<>();

    private final Clock clock;

    public MockDownstreamController(Clock clock) {
        this.clock = clock;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> handle(
            @RequestParam(defaultValue = "success") String mode,
            @RequestParam(defaultValue = "0") long delayMs,
            @RequestParam(defaultValue = DEFAULT_IDEMPOTENCY_WINDOW_MS + "") long idemWindowMs,
            @RequestHeader(name = "X-Job-Id", required = false) String jobId,
            @RequestHeader(name = "X-Idempotency-Key", required = false) String idempotencyKey,
            @RequestBody(required = false) String payload) throws InterruptedException {

        requestTimes.add(Instant.now(clock));
        if (jobId != null) {
            requestsByJobId.computeIfAbsent(jobId, k -> new AtomicInteger()).incrementAndGet();
        }

        // Dedup check happens at ingress, before any work — the whole point of the key.
        if (idempotencyKey != null) {
            Instant committedAt = committedKeys.get(idempotencyKey);
            if (committedAt != null
                    && Duration.between(committedAt, Instant.now(clock)).toMillis() <= idemWindowMs) {
                return ResponseEntity.status(HttpStatus.CONFLICT)
                        .body(Map.of("status", "duplicate",
                                "message", "idempotency key already accepted within window"));
            }
        }

        if (delayMs > 0) {
            Thread.sleep(Math.min(delayMs, MAX_DELAY_MS));
        }

        return switch (mode.toLowerCase()) {
            // Clean rejection: nothing committed, no key recorded — a retry starts fresh.
            case "fail" -> ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("status", "error", "message", "mock downstream configured to fail"));
            // The race: commit the work AND record the key, then report failure anyway.
            case "commit-fail" -> {
                commit(jobId, idempotencyKey);
                yield ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .body(Map.of("status", "error",
                                "message", "mock downstream committed the work but failed to respond"));
            }
            default -> {
                commit(jobId, idempotencyKey);
                yield ResponseEntity.ok(Map.of("status", "ok"));
            }
        };
    }

    private void commit(String jobId, String idempotencyKey) {
        if (jobId != null) {
            processedByJobId.computeIfAbsent(jobId, k -> new AtomicInteger()).incrementAndGet();
        }
        if (idempotencyKey != null) {
            committedKeys.put(idempotencyKey, Instant.now(clock));
        }
    }

    /** Requests vs actually-committed work, per job — for demos and load-test forensics. */
    @GetMapping("/hits")
    public Map<String, Object> hits() {
        return Map.of("requests", snapshot(requestsByJobId), "processed", snapshot(processedByJobId));
    }

    private static Map<String, Integer> snapshot(Map<String, AtomicInteger> counters) {
        return counters.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().get()));
    }

    // ---- direct accessors for tests --------------------------------------------------------

    public int hitCount(String jobId) {
        AtomicInteger n = requestsByJobId.get(jobId);
        return n == null ? 0 : n.get();
    }

    public int processedCount(String jobId) {
        AtomicInteger n = processedByJobId.get(jobId);
        return n == null ? 0 : n.get();
    }

    public java.util.List<Instant> requestTimes() {
        return java.util.List.copyOf(requestTimes);
    }

    public void reset() {
        requestsByJobId.clear();
        processedByJobId.clear();
        committedKeys.clear();
        requestTimes.clear();
    }
}
