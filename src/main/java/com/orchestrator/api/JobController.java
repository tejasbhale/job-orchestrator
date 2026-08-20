package com.orchestrator.api;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.orchestrator.api.dto.JobResponse;
import com.orchestrator.api.dto.SubmitJobRequest;
import com.orchestrator.service.JobService;

import jakarta.validation.Valid;

@RestController
@RequestMapping("/jobs")
public class JobController {

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    /**
     * Accepts a job, assigns it an id, stores it in QUEUED, and enqueues it.
     *
     * @return 201 Created with the job's current state.
     */
    @PostMapping
    public ResponseEntity<JobResponse> submit(@Valid @RequestBody SubmitJobRequest request) {
        JobResponse created = jobService.submit(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(created);
    }

    /**
     * @return 200 with the job's current state, or 404 if no such job.
     */
    @GetMapping("/{id}")
    public ResponseEntity<JobResponse> get(@PathVariable String id) {
        return jobService.find(id)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
}
