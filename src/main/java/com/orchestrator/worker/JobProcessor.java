package com.orchestrator.worker;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import com.orchestrator.domain.Job;
import com.orchestrator.domain.JobState;
import com.orchestrator.metrics.OrchestratorMetrics;
import com.orchestrator.store.JobRepository;
import com.orchestrator.domain.JobStateMachine;

/**
 * Processes one job end-to-end: claim it as RUNNING, dispatch it downstream, record the
 * outcome. Every transition goes through {@link JobStateMachine#validateTransition}, so an
 * illegal move is a loud failure, not a silent corruption.
 *
 * <p>Outcome handling:
 * <ul>
 *   <li><b>SUCCESS</b> — COMPLETED.</li>
 *   <li><b>DUPLICATE</b> — COMPLETED too: the downstream has already accepted this job's
 *       idempotency key, meaning an earlier attempt landed even though its response was lost.
 *       Re-dispatching would double-process; dead-lettering would discard finished work.</li>
 *   <li><b>FAILURE</b> — RETRYING with exponential backoff while attempts remain, else
 *       DEAD_LETTERED with the failure reason recorded.</li>
 * </ul>
 */
@Component
public class JobProcessor {

    private static final Logger log = LoggerFactory.getLogger(JobProcessor.class);

    private final JobRepository repository;
    private final JobStateMachine stateMachine;
    private final DownstreamClient downstreamClient;
    private final RetryPolicy retryPolicy;
    private final RateLimiter rateLimiter;
    private final OrchestratorMetrics metrics;
    private final Clock clock;

    public JobProcessor(JobRepository repository,
                        JobStateMachine stateMachine,
                        DownstreamClient downstreamClient,
                        RetryPolicy retryPolicy,
                        RateLimiter rateLimiter,
                        OrchestratorMetrics metrics,
                        Clock clock) {
        this.repository = repository;
        this.stateMachine = stateMachine;
        this.downstreamClient = downstreamClient;
        this.retryPolicy = retryPolicy;
        this.rateLimiter = rateLimiter;
        this.metrics = metrics;
        this.clock = clock;
    }

    /**
     * @param jobId      id popped from the queue
     * @param workerName which worker is processing it (for logs/traceability)
     */
    public void process(String jobId, String workerName) {
        Optional<Job> found = repository.findById(jobId);
        if (found.isEmpty()) {
            // Queue entry with no hash: deleted or expired out from under us. Log and move on.
            log.warn("[{}] job {} was on the queue but has no state hash; skipping", workerName, jobId);
            return;
        }
        Job job = found.get();

        // Defensive gate: only claim jobs the state machine says can start running. A job in any
        // other state reaching here means a duplicate delivery or an operator replaying ids —
        // skipping (rather than throwing) keeps the worker loop alive and the job untouched.
        if (!stateMachine.canTransition(job.getState(), JobState.RUNNING)) {
            log.warn("[{}] job {} is {}; cannot start it, skipping", workerName, jobId, job.getState());
            return;
        }

        transition(job, JobState.RUNNING);

        // Rate-limit gate, before the attempt counter: a deferral is congestion handling, not
        // a failure. If it consumed attempts, sustained throttling would dead-letter jobs that
        // were never actually tried. `attempts` keeps meaning "real dispatches".
        if (!rateLimiter.tryAcquire(job.getTargetService())) {
            Duration deferral = rateLimiter.retryDelay();
            metrics.rateLimitRejected();
            transition(job, JobState.RETRYING);
            repository.save(job);
            repository.scheduleRetry(job.getId(), Instant.now(clock).plus(deferral));
            log.info("[{}] job {} rate-limited for {}; deferred {} (no attempt consumed)",
                    workerName, jobId, job.getTargetService(), deferral);
            return;
        }

        job.setAssignedWorker(workerName); // informational only: which chef claimed it (rides the existing save)
        job.setAttempts(job.getAttempts() + 1);
        repository.save(job);
        log.info("[{}] job {} attempt {} -> dispatching to {}",
                workerName, jobId, job.getAttempts(), job.getTargetService());

        long dispatchStart = System.nanoTime();
        DispatchResult result = downstreamClient.dispatch(job);
        metrics.recordDispatch(result.outcome(), System.nanoTime() - dispatchStart);
        switch (result.outcome()) {
            case SUCCESS -> complete(job, workerName, "COMPLETED");
            case DUPLICATE -> complete(job, workerName,
                    "COMPLETED (duplicate idempotency key: an earlier attempt was already accepted downstream)");
            case FAILURE -> onFailure(job, result.reason(), workerName);
        }
    }

    private void complete(Job job, String workerName, String logSuffix) {
        job.setFailureReason(null); // a stale reason from an earlier failed attempt no longer applies
        transition(job, JobState.COMPLETED);
        repository.save(job);
        log.info("[{}] job {} {}", workerName, job.getId(), logSuffix);
    }

    /**
     * While attempts remain: park the job in the retry set with exponential backoff; the
     * scheduler re-queues it when due. Once exhausted: dead-letter with the reason recorded.
     * Either way the failure reason is persisted, so a job seen mid-retry shows why it's
     * retrying, and a dead-lettered job shows what finally killed it.
     */
    private void onFailure(Job job, String reason, String workerName) {
        job.setFailureReason(reason);
        if (retryPolicy.isExhausted(job.getAttempts())) {
            transition(job, JobState.DEAD_LETTERED);
            repository.save(job);
            log.warn("[{}] job {} DEAD_LETTERED after {}/{} attempts: {}",
                    workerName, job.getId(), job.getAttempts(), retryPolicy.maxAttempts(), reason);
            return;
        }
        Duration delay = retryPolicy.delayFor(job.getAttempts());
        metrics.retryScheduled();
        transition(job, JobState.RETRYING);
        repository.save(job);
        repository.scheduleRetry(job.getId(), Instant.now(clock).plus(delay));
        log.info("[{}] job {} RETRYING in {} (attempt {}/{}): {}",
                workerName, job.getId(), delay, job.getAttempts(), retryPolicy.maxAttempts(), reason);
    }

    private void transition(Job job, JobState to) {
        stateMachine.validateTransition(job.getState(), to);
        job.setState(to);
        job.setUpdatedAt(Instant.now(clock));
        metrics.jobEnteredState(to);
    }
}
