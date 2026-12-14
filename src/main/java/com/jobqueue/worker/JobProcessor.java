package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import com.jobqueue.entity.JobStatus;
import com.jobqueue.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class JobProcessor {

    private static final Logger log = LoggerFactory.getLogger(JobProcessor.class);

    private final JobRepository jobRepository;
    private final Map<String, JobHandler> handlers;

    public JobProcessor(JobRepository jobRepository, List<JobHandler> handlerList) {
        this.jobRepository = jobRepository;
        this.handlers = handlerList.stream()
                .collect(Collectors.toMap(JobHandler::type, Function.identity()));
    }

    /** Returns the job if it should run, or null if it should be skipped. */
    @Transactional
    public Job start(UUID id) {
        Job job = jobRepository.findById(id).orElse(null);
        if (job == null) {
            log.warn("Job {} not found, skipping", id);
            return null;
        }
        if (job.getStatus() == JobStatus.COMPLETED || job.getStatus() == JobStatus.CANCELLED) {
            log.info("Job {} already {}, skipping", id, job.getStatus());
            return null;
        }
        job.setStatus(JobStatus.PROCESSING);
        job.setAttempts(job.getAttempts() + 1);
        return jobRepository.save(job);
    }

    public Map<String, Object> run(Job job) throws Exception {
        JobHandler handler = handlers.get(job.getType());
        if (handler == null) {
            throw new IllegalStateException("No handler for type " + job.getType());
        }
        return handler.execute(job);
    }

    @Transactional
    public void complete(UUID id, Map<String, Object> result) {
        Job job = jobRepository.findById(id).orElseThrow();
        job.setStatus(JobStatus.COMPLETED);
        job.setResult(result);
        job.setErrorMessage(null);
        jobRepository.save(job);
    }

    @Transactional
    public void fail(UUID id, String error) {
        Job job = jobRepository.findById(id).orElseThrow();
        job.setStatus(JobStatus.FAILED);
        job.setErrorMessage(error);
        jobRepository.save(job);
    }
}