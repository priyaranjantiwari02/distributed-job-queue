package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import com.jobqueue.entity.JobStatus;
import com.jobqueue.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class JobProcessor {

    private static final Logger log = LoggerFactory.getLogger(JobProcessor.class);

    private final JobRepository jobRepository;
    private final Map<String, JobHandler> handlers;
    private final long baseDelayMs;
    private final long maxDelayMs;

    public JobProcessor(JobRepository jobRepository, List<JobHandler> handlerList,
            @Value("${jobqueue.retry.base-delay-ms}") long baseDelayMs,
            @Value("${jobqueue.retry.max-delay-ms}") long maxDelayMs) {
        this.jobRepository = jobRepository;
        this.handlers = handlerList.stream()
                .collect(Collectors.toMap(JobHandler::type, Function.identity()));
        this.baseDelayMs = baseDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    /** Returns the job if it should run, or null if it should be skipped. */
    @Transactional
    public Job start(UUID id) {
        Job job = jobRepository.findById(id).orElse(null);
        if (job == null) {
            log.warn("Job {} not found, skipping", id);
            return null;
        }
        JobStatus s = job.getStatus();
        if (s == JobStatus.COMPLETED || s == JobStatus.CANCELLED || s == JobStatus.FAILED) {
            log.info("Job {} already {}, skipping", id, s);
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
        job.setNextRunAt(null);
        jobRepository.save(job);
    }

    /** Returns true if the job is out of attempts and is now dead (FAILED). */
    @Transactional
    public boolean fail(UUID id, String error) {
        Job job = jobRepository.findById(id).orElseThrow();
        job.setErrorMessage(error);
        if (job.getAttempts() >= job.getMaxAttempts()) {
            job.setStatus(JobStatus.FAILED);
            job.setNextRunAt(null);
            jobRepository.save(job);
            log.error("Job {} is dead after {} attempts", id, job.getAttempts());
            return true;
        }
        long delay = backoffMs(job.getAttempts());
        job.setStatus(JobStatus.RETRY_WAIT);
        job.setNextRunAt(Instant.now().plusMillis(delay));
        jobRepository.save(job);
        log.warn("Job {} failed (attempt {}/{}), retrying in {} ms",
                id, job.getAttempts(), job.getMaxAttempts(), delay);
        return false;
    }

    /** True if the job crashed workers on every allowed attempt and is now dead. */
    @Transactional
    public boolean abandonIfExhausted(UUID id) {
        Job job = jobRepository.findById(id).orElse(null);
        if (job == null)
            return false;
        if (job.getStatus() == JobStatus.PROCESSING && job.getAttempts() >= job.getMaxAttempts()) {
            job.setStatus(JobStatus.FAILED);
            job.setErrorMessage("Worker crashed or timed out on every attempt");
            job.setNextRunAt(null);
            jobRepository.save(job);
            return true;
        }
        return false;
    }

    long backoffMs(int attempts) {
        long exp = baseDelayMs * (1L << Math.min(attempts - 1, 20));
        long capped = Math.min(exp, maxDelayMs);
        return capped / 2 + ThreadLocalRandom.current().nextLong(capped / 2 + 1); // jitter
    }
}