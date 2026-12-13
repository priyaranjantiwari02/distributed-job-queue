package com.jobqueue.service;

import com.jobqueue.dto.CreateJobRequest;
import com.jobqueue.dto.JobResponse;
import com.jobqueue.entity.Job;
import com.jobqueue.entity.JobStatus;
import com.jobqueue.exception.JobNotFoundException;
import com.jobqueue.queue.JobQueue;
import com.jobqueue.repository.JobRepository;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
public class JobService {

    private final JobRepository jobRepository;
    private final JobQueue jobQueue;

    public JobService(JobRepository jobRepository, JobQueue jobQueue) {
        this.jobRepository = jobRepository;
        this.jobQueue = jobQueue;
    }

    @Transactional
    public Job submit(CreateJobRequest req) {
        Job job = new Job();
        job.setType(req.type());
        job.setPayload(req.payload());
        job.setStatus(JobStatus.PENDING);
        if (req.priority() != null) job.setPriority(req.priority());
        if (req.maxAttempts() != null) job.setMaxAttempts(req.maxAttempts());
        Job saved = jobRepository.save(job);
        jobQueue.enqueue(saved.getId());
        return saved;
    }

    @Transactional(readOnly = true)
    public JobResponse get(UUID id) {
        return jobRepository.findById(id)
                .map(JobResponse::from)
                .orElseThrow(() -> new JobNotFoundException(id));
    }

    @Transactional(readOnly = true)
    public List<JobResponse> list(JobStatus status, int page, int size) {
        PageRequest pr = PageRequest.of(page, Math.min(size, 100),
                Sort.by(Sort.Direction.DESC, "createdAt"));
        var result = (status == null)
                ? jobRepository.findAll(pr)
                : jobRepository.findByStatus(status, pr);
        return result.map(JobResponse::from).getContent();
    }
}