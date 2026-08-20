package com.orchestrator.worker;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import com.orchestrator.config.OrchestratorProperties;
import com.orchestrator.store.JobRepository;

/**
 * Owns the lifecycle of the dispatcher workers in this process: starts
 * {@code orchestrator.worker.count} threads once the application context is ready, and stops
 * them cleanly on shutdown.
 *
 * <p>{@link SmartLifecycle} (rather than {@code @PostConstruct}) so workers start only after
 * the whole context — including the web server and Redis connectivity — is up, and stop
 * *before* the context tears down the beans they depend on.
 *
 * <p>"Multiple worker instances" scales on two axes: threads in one process (this class), and
 * multiple processes/containers pointed at the same Redis (deployment). Both rely on the same
 * BLPOP atomicity; neither knows about the other.
 */
@Component
public class WorkerPool implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);

    private final OrchestratorProperties properties;
    private final JobRepository repository;
    private final JobProcessor processor;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService executor;

    public WorkerPool(OrchestratorProperties properties, JobRepository repository, JobProcessor processor) {
        this.properties = properties;
        this.repository = repository;
        this.processor = processor;
    }

    @Override
    public void start() {
        if (!properties.worker().enabled()) {
            log.info("Worker pool disabled (orchestrator.worker.enabled=false); API-only instance");
            return;
        }
        int count = properties.worker().count();
        running.set(true);

        AtomicInteger threadIndex = new AtomicInteger();
        executor = Executors.newFixedThreadPool(count, r -> {
            Thread t = new Thread(r, "dispatcher-worker-" + threadIndex.getAndIncrement());
            t.setDaemon(true);
            return t;
        });
        for (int i = 0; i < count; i++) {
            // Display name only ("Order Up!" kitchen metaphor); thread names stay technical.
            String chefName = "Chef " + (properties.worker().chefOffset() + i + 1);
            executor.submit(new DispatcherWorker(
                    chefName, repository, processor, properties.worker().popTimeout(), running::get));
        }
        log.info("Worker pool started: {} workers ({})", count,
                count == 0 ? "-" : "Chef " + (properties.worker().chefOffset() + 1)
                        + "..Chef " + (properties.worker().chefOffset() + count));
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        log.info("Worker pool stopping...");
        executor.shutdownNow(); // interrupts workers blocked in BLPOP
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                log.warn("Worker pool did not stop within 10s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        log.info("Worker pool stopped");
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
