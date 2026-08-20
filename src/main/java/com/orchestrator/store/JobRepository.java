package com.orchestrator.store;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

import com.orchestrator.domain.Job;
import com.orchestrator.domain.JobState;

/**
 * Redis-backed persistence for jobs.
 *
 * <ul>
 *   <li>Job state lives in a hash at {@code job:{id}} with fields
 *       id, type, state, attempts, payload, targetService, createdAt, updatedAt.</li>
 *   <li>The work queue is a Redis list at {@code jobs:queue}. New jobs are RPUSH-ed to the
 *       tail; workers LPOP from the head, giving FIFO ordering.</li>
 *   <li>The retry delay queue is a sorted set at {@code jobs:retry}: member = job id,
 *       score = epoch-millis when the job becomes due. A scheduler promotes due ids back onto
 *       the work queue. A sorted set (not a list) because retries are ordered by
 *       ready-time, not arrival-time.</li>
 * </ul>
 *
 * We use {@link StringRedisTemplate} (plain string serialization) rather than a JSON/object
 * template so the data is human-inspectable with {@code redis-cli HGETALL job:{id}} — useful
 * for debugging the pipeline and defensible as an intentionally simple, transparent encoding.
 */
@Repository
public class JobRepository {

    static final String QUEUE_KEY = "jobs:queue";
    static final String RETRY_KEY = "jobs:retry";

    // Hash field names (kept as constants so the store and any consumer agree on the schema).
    static final String F_ID = "id";
    static final String F_TYPE = "type";
    static final String F_STATE = "state";
    static final String F_ATTEMPTS = "attempts";
    static final String F_PAYLOAD = "payload";
    static final String F_TARGET_SERVICE = "targetService";
    static final String F_CREATED_AT = "createdAt";
    static final String F_UPDATED_AT = "updatedAt";
    static final String F_FAILURE_REASON = "failureReason";
    static final String F_ASSIGNED_WORKER = "assignedWorker";

    private final StringRedisTemplate redis;

    public JobRepository(StringRedisTemplate redis) {
        this.redis = redis;
    }

    static String jobKey(String id) {
        return "job:" + id;
    }

    /**
     * Persists a new job's hash and pushes its id onto the queue. Callers are expected to pass
     * a job already in {@link JobState#QUEUED}.
     */
    public void createAndEnqueue(Job job) {
        writeHash(job);
        redis.opsForList().rightPush(QUEUE_KEY, job.getId());
    }

    /**
     * Writes (creates or overwrites) the full job hash. Used both for initial creation and for
     * state updates as the job moves through the pipeline.
     */
    public void save(Job job) {
        writeHash(job);
    }

    private void writeHash(Job job) {
        Map<String, String> hash = Map.of(
                F_ID, job.getId(),
                F_TYPE, nullToEmpty(job.getType()),
                F_STATE, job.getState().name(),
                F_ATTEMPTS, Integer.toString(job.getAttempts()),
                F_PAYLOAD, nullToEmpty(job.getPayload()),
                F_TARGET_SERVICE, nullToEmpty(job.getTargetService()),
                F_CREATED_AT, job.getCreatedAt().toString(),
                F_UPDATED_AT, job.getUpdatedAt().toString(),
                F_FAILURE_REASON, nullToEmpty(job.getFailureReason()),
                F_ASSIGNED_WORKER, nullToEmpty(job.getAssignedWorker()));
        redis.opsForHash().putAll(jobKey(job.getId()), hash);
    }

    /**
     * Blocks up to {@code timeout} waiting for a job id on the queue (Redis BLPOP).
     *
     * <p>BLPOP is atomic: when multiple workers block on the same list, Redis delivers each
     * popped element to exactly one of them. That single property is what lets us run N
     * concurrent workers with no locking or claim protocol — a job id can only ever be
     * consumed once.
     *
     * @return the popped job id, or empty if the timeout elapsed with nothing queued
     */
    public Optional<String> popQueued(Duration timeout) {
        return Optional.ofNullable(redis.opsForList().leftPop(QUEUE_KEY, timeout));
    }

    public Optional<Job> findById(String id) {
        Map<Object, Object> raw = redis.opsForHash().entries(jobKey(id));
        if (raw.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(fromHash(raw));
    }

    private Job fromHash(Map<Object, Object> raw) {
        return new Job(
                str(raw, F_ID),
                str(raw, F_TYPE),
                str(raw, F_PAYLOAD),
                str(raw, F_TARGET_SERVICE),
                JobState.valueOf(str(raw, F_STATE)),
                Integer.parseInt(str(raw, F_ATTEMPTS)),
                Instant.parse(str(raw, F_CREATED_AT)),
                Instant.parse(str(raw, F_UPDATED_AT)),
                emptyToNull(str(raw, F_FAILURE_REASON)),
                emptyToNull(str(raw, F_ASSIGNED_WORKER)));
    }

    private static String str(Map<Object, Object> raw, String field) {
        Object v = raw.get(field);
        return v == null ? null : v.toString();
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }

    private static String emptyToNull(String s) {
        return (s == null || s.isEmpty()) ? null : s;
    }

    // ---- depth accessors (for metrics gauges; LLEN and ZCARD are both O(1)) ----------------

    /** @return jobs currently waiting on the main work queue */
    public long queueDepth() {
        Long size = redis.opsForList().size(QUEUE_KEY);
        return size == null ? 0 : size;
    }

    /** @return jobs parked in the retry delay set, waiting for their backoff to elapse */
    public long retryPendingCount() {
        Long size = redis.opsForZSet().zCard(RETRY_KEY);
        return size == null ? 0 : size;
    }

    // ---- retry delay queue ---------------------------------------------------------------

    /**
     * Parks a job until {@code readyAt}, when the scheduler will move it back onto the work
     * queue. ZADD overwrites the score if the id is somehow already present, which is the
     * safe behaviour (latest schedule wins).
     */
    public void scheduleRetry(String jobId, Instant readyAt) {
        redis.opsForZSet().add(RETRY_KEY, jobId, readyAt.toEpochMilli());
    }

    /**
     * Moves jobs whose ready-time has arrived from the retry set onto the work queue.
     *
     * <p>Safe with concurrent schedulers (multiple orchestrator processes) without a lock or
     * Lua: ZREM returns how many members *this caller* removed, so when two schedulers race on
     * the same id, exactly one sees 1 and enqueues it — the other sees 0 and skips. A job can
     * therefore never be promoted twice.
     *
     * @return how many jobs were promoted
     */
    public int promoteDueRetries(Instant now, int maxBatch) {
        var due = redis.opsForZSet().rangeByScore(RETRY_KEY, 0, now.toEpochMilli(), 0, maxBatch);
        if (due == null || due.isEmpty()) {
            return 0;
        }
        int promoted = 0;
        for (String jobId : due) {
            Long removed = redis.opsForZSet().remove(RETRY_KEY, jobId);
            if (removed != null && removed == 1) {
                redis.opsForList().rightPush(QUEUE_KEY, jobId);
                promoted++;
            }
        }
        return promoted;
    }
}
