package com.jobqueue.controller;

import com.jobqueue.dto.CreateJobRequest;
import com.jobqueue.dto.JobResponse;
import com.jobqueue.dto.SubmitJobResponse;
import com.jobqueue.entity.Job;
import com.jobqueue.entity.JobStatus;
import com.jobqueue.service.JobService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/jobs")
public class JobController {

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    @PostMapping
    public ResponseEntity<SubmitJobResponse> submit(@Valid @RequestBody CreateJobRequest request) {
        Job job = jobService.submit(request);
        SubmitJobResponse body = new SubmitJobResponse(
                job.getId(), job.getStatus().name(), "Job submitted successfully");
        return ResponseEntity.status(HttpStatus.CREATED).body(body);
    }

    @GetMapping("/{id}")
    public JobResponse get(@PathVariable UUID id) {
        return jobService.get(id);
    }

    @GetMapping
    public List<JobResponse> list(@RequestParam(required = false) JobStatus status,
                                  @RequestParam(defaultValue = "0") int page,
                                  @RequestParam(defaultValue = "20") int size) {
        return jobService.list(status, page, size);
    }
}