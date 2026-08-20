package com.orchestrator.orderup;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import com.orchestrator.domain.Job;
import com.orchestrator.store.JobRepository;

/**
 * Read-only listing of recent jobs for the Order Up! board.
 *
 * <p>DEMO-SCALE ON PURPOSE: enumerates {@code job:*} keys with KEYS (O(n)) and fetches each
 * hash — perfectly fine for the hundreds of jobs a demo produces, wrong for production scale.
 * The production answer is a proper read model (an index the write path maintains), which
 * would touch core write logic — exactly what this presentation phase must not do. So the
 * demo pays a read-side cost to keep the engine untouched.
 */
@Service
public class OrderQueryService {

    /**
     * Hard cap on keys examined per listing, so a huge backlog can't melt the demo endpoint.
     * KEYS returns an UNORDERED set, so this cap must be generous: newest-first ordering only
     * happens after fetching, and a cap smaller than the total job count would drop an
     * arbitrary subset (including brand-new orders — found the hard way).
     */
    private static final int MAX_KEYS = 2000;
    private static final int MAX_RESULTS = 100;

    private final StringRedisTemplate redis;
    private final JobRepository repository;

    public OrderQueryService(StringRedisTemplate redis, JobRepository repository) {
        this.redis = redis;
        this.repository = repository;
    }

    /** @return up to {@value #MAX_RESULTS} most recently created jobs, newest first. */
    public List<Job> recentJobs() {
        Set<String> keys = redis.keys("job:*");
        if (keys == null || keys.isEmpty()) {
            return List.of();
        }
        List<Job> jobs = new ArrayList<>();
        int examined = 0;
        for (String key : keys) {
            if (++examined > MAX_KEYS) {
                break;
            }
            repository.findById(key.substring("job:".length())).ifPresent(jobs::add);
        }
        jobs.sort(Comparator.comparing(Job::getCreatedAt).reversed());
        return jobs.size() > MAX_RESULTS ? jobs.subList(0, MAX_RESULTS) : jobs;
    }
}
