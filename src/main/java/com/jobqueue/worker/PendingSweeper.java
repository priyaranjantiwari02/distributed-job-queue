package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import com.jobqueue.queue.JobQueue;
import com.jobqueue.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Component
@ConditionalOnProperty(name = "jobqueue.worker.enabled", havingValue = "true")
public class PendingSweeper {

    private static final Logger log = LoggerFactory.getLogger(PendingSweeper.class);

    private final JobRepository jobRepository;
    private final JobQueue jobQueue;
    private final long minAgeSeconds;

    public PendingSweeper(JobRepository jobRepository, JobQueue jobQueue,
                          @Value("${jobqueue.sweeper.min-age-seconds}") long minAgeSeconds) {
        this.jobRepository = jobRepository;
        this.jobQueue = jobQueue;
        this.minAgeSeconds = minAgeSeconds;
    }

    @Scheduled(fixedDelayString = "${jobqueue.sweeper.interval-ms}")
    @Transactional
    public void sweep() {
        List<Job> stale = jobRepository.lockStalePending(minAgeSeconds, 50);
        if (stale.isEmpty()) return;

        List<UUID> ids = new ArrayList<>();
        for (Job job : stale) {
            job.setUpdatedAt(Instant.now()); // so it is not swept again immediately
            ids.add(job.getId());
        }
        jobRepository.saveAll(stale);

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                for (UUID id : ids) {
                    try {
                        jobQueue.enqueue(id);
                    } catch (Exception e) {
                        log.error("Sweeper could not enqueue {}", id, e);
                    }
                }
            }
        });
        log.warn("Sweeper re-enqueued {} stale PENDING job(s)", ids.size());
    }
}