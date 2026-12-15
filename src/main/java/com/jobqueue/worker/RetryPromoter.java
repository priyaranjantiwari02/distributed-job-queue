package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import com.jobqueue.entity.JobStatus;
import com.jobqueue.queue.JobQueue;
import com.jobqueue.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Component
@ConditionalOnProperty(name = "jobqueue.worker.enabled", havingValue = "true")
public class RetryPromoter {

    private static final Logger log = LoggerFactory.getLogger(RetryPromoter.class);

    private final JobRepository jobRepository;
    private final JobQueue jobQueue;

    public RetryPromoter(JobRepository jobRepository, JobQueue jobQueue) {
        this.jobRepository = jobRepository;
        this.jobQueue = jobQueue;
    }

    @Scheduled(fixedDelay = 1000)
    @Transactional
    public void promoteDueRetries() {
        List<Job> due = jobRepository.lockDueRetries(50);
        if (due.isEmpty()) return;

        List<UUID> ids = new ArrayList<>();
        for (Job job : due) {
            job.setStatus(JobStatus.PENDING);
            job.setNextRunAt(null);
            ids.add(job.getId());
        }
        jobRepository.saveAll(due);

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                for (UUID id : ids) {
                    try {
                        jobQueue.enqueue(id);
                    } catch (Exception e) {
                        // Job is PENDING in Postgres; the Phase 5b sweeper will re-enqueue it
                        log.error("Failed to re-enqueue retry {}", id, e);
                    }
                }
            }
        });
        log.info("Promoted {} job(s) from RETRY_WAIT to the queue", ids.size());
    }
}