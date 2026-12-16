package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import com.jobqueue.queue.JobQueue;

import java.net.InetAddress;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "jobqueue.worker.enabled", havingValue = "true")
public class JobWorker implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(JobWorker.class);

    private final StringRedisTemplate redis;
    private final JobProcessor processor;
    private final JobQueue jobQueue;
    private final String streamKey;
    private final String group;
    private final int concurrency;
    private final long blockMs;
    private final JobMetrics metrics;

    private volatile boolean running = false;
    private ExecutorService pool;
    private String consumerName;

    public JobWorker(StringRedisTemplate redis, JobProcessor processor, JobQueue jobQueue,
            JobMetrics metrics,
            @Value("${jobqueue.stream-key}") String streamKey,
            @Value("${jobqueue.consumer-group}") String group,
            @Value("${jobqueue.worker.concurrency}") int concurrency,
            @Value("${jobqueue.worker.block-ms}") long blockMs) {
        this.redis = redis;
        this.processor = processor;
        this.jobQueue = jobQueue;
        this.metrics = metrics;
        this.streamKey = streamKey;
        this.group = group;
        this.concurrency = concurrency;
        this.blockMs = blockMs;
    }

    @Override
    public void start() {
        consumerName = hostname() + "-" + UUID.randomUUID().toString().substring(0, 8);
        pool = Executors.newFixedThreadPool(concurrency);
        running = true;
        for (int i = 0; i < concurrency; i++) {
            final String name = consumerName + "-t" + i;
            pool.submit(() -> loop(name));
        }
        log.info("Worker started: {} threads, consumer prefix {}", concurrency, consumerName);
    }

    private void loop(String name) {
        Consumer consumer = Consumer.from(group, name);
        StreamReadOptions options = StreamReadOptions.empty()
                .count(1).block(Duration.ofMillis(blockMs));
        while (running) {
            try {
                List<MapRecord<String, Object, Object>> records = redis.opsForStream().read(
                        consumer, options, StreamOffset.create(streamKey, ReadOffset.lastConsumed()));
                if (records == null || records.isEmpty())
                    continue;
                for (MapRecord<String, Object, Object> record : records) {
                    handle(record);
                }
            } catch (Exception e) {
                if (!running)
                    break;
                log.error("Worker loop error, retrying in 1s", e);
                sleep(1000);
            }
        }
    }

    void handle(MapRecord<String, Object, Object> record) {
        UUID jobId = UUID.fromString(record.getValue().get("jobId").toString());
        try {
            Job job = processor.start(jobId);
            if (job != null) {
                long t0 = System.nanoTime();
                try {
                    var result = processor.run(job);
                    metrics.processing.record(System.nanoTime() - t0, TimeUnit.NANOSECONDS);
                    processor.complete(jobId, result);
                    metrics.completed.increment();
                } catch (Exception e) {
                    metrics.processing.record(System.nanoTime() - t0, TimeUnit.NANOSECONDS);
                    log.error("Job {} failed", jobId, e);
                    String msg = String.valueOf(e.getMessage());
                    boolean dead = processor.fail(jobId, msg);
                    if (dead) {
                        metrics.dead.increment();
                        try {
                            jobQueue.deadLetter(jobId, msg);
                        } catch (Exception dlqError) {
                            log.error("Could not write job {} to the DLQ", jobId, dlqError);
                        }
                    } else {
                        metrics.retried.increment();
                    }
                }
            }
            // Ack only after the final status is in Postgres
            redis.opsForStream().acknowledge(streamKey, group, record.getId());
            // Safe to delete: Postgres holds the durable record, so the stream only tracks
            // unfinished work
            redis.opsForStream().delete(streamKey, record.getId());
        } catch (Exception e) {
            // No ack: the message stays pending so it can be recovered
            log.error("Could not finish handling job {}; leaving it pending", jobId, e);
        }
    }

    @Override
    public void stop() {
        log.info("Worker stopping: no new jobs, finishing in-flight work");
        running = false;
        if (pool != null) {
            pool.shutdown(); // stop accepting work, do NOT interrupt running jobs
            try {
                if (!pool.awaitTermination(30, TimeUnit.SECONDS)) {
                    log.warn("In-flight jobs did not finish in 30s; interrupting. Recovery will re-run them.");
                    pool.shutdownNow();
                }
            } catch (InterruptedException e) {
                pool.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        log.info("Worker stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "worker";
        }
    }
}