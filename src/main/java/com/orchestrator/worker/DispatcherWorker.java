package com.orchestrator.worker;

import java.time.Duration;
import java.util.function.BooleanSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.orchestrator.store.JobRepository;

/**
 * One dispatcher worker: an endless loop of "block on the queue, process what you get".
 *
 * <p>Not a Spring bean — the {@link WorkerPool} constructs as many instances as configured and
 * runs each on its own thread. Concurrency safety comes from BLPOP's atomicity (each popped id
 * goes to exactly one worker), so the workers share nothing and need no coordination.
 *
 * <p>Error philosophy: the loop must survive anything a single job can throw at it. A failed
 * job affects that job's state only; a Redis outage backs off and retries. The only ways out of
 * the loop are the shutdown flag and thread interruption.
 */
public class DispatcherWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(DispatcherWorker.class);

    /** Pause after an unexpected error (e.g. Redis down) so a dead dependency doesn't hot-spin. */
    private static final long ERROR_BACKOFF_MS = 1_000;

    private final String name;
    private final JobRepository repository;
    private final JobProcessor processor;
    private final Duration popTimeout;
    private final BooleanSupplier running;

    public DispatcherWorker(String name,
                            JobRepository repository,
                            JobProcessor processor,
                            Duration popTimeout,
                            BooleanSupplier running) {
        this.name = name;
        this.repository = repository;
        this.processor = processor;
        this.popTimeout = popTimeout;
        this.running = running;
    }

    @Override
    public void run() {
        log.info("[{}] started (pop timeout {})", name, popTimeout);
        while (running.getAsBoolean() && !Thread.currentThread().isInterrupted()) {
            try {
                repository.popQueued(popTimeout)
                        .ifPresent(jobId -> processor.process(jobId, name));
            } catch (Exception e) {
                if (Thread.currentThread().isInterrupted() || !running.getAsBoolean()) {
                    break; // interrupted mid-BLPOP during shutdown — normal exit
                }
                log.error("[{}] worker loop error: {}", name, e.getMessage());
                try {
                    Thread.sleep(ERROR_BACKOFF_MS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        log.info("[{}] stopped", name);
    }
}
