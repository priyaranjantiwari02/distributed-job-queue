package com.jobqueue.worker;

import com.jobqueue.queue.JobQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.PendingMessages;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Component
@ConditionalOnProperty(name = "jobqueue.worker.enabled", havingValue = "true")
public class RecoveryTask {

    private static final Logger log = LoggerFactory.getLogger(RecoveryTask.class);

    private final StringRedisTemplate redis;
    private final JobWorker worker;
    private final JobProcessor processor;
    private final JobQueue jobQueue;
    private final String streamKey;
    private final String group;
    private final long idleMs;
    private final String recoveryConsumer = "recovery-" + UUID.randomUUID().toString().substring(0, 8);

    public RecoveryTask(StringRedisTemplate redis, JobWorker worker, JobProcessor processor,
                        JobQueue jobQueue,
                        @Value("${jobqueue.stream-key}") String streamKey,
                        @Value("${jobqueue.consumer-group}") String group,
                        @Value("${jobqueue.recovery.idle-ms}") long idleMs) {
        this.redis = redis;
        this.worker = worker;
        this.processor = processor;
        this.jobQueue = jobQueue;
        this.streamKey = streamKey;
        this.group = group;
        this.idleMs = idleMs;
    }

    @Scheduled(fixedDelayString = "${jobqueue.recovery.interval-ms}")
    public void recover() {
        try {
            PendingMessages pending = redis.opsForStream()
                    .pending(streamKey, group, Range.unbounded(), 100);
            if (pending == null || pending.isEmpty()) return;

            List<RecordId> stale = new ArrayList<>();
            for (PendingMessage m : pending) {
                if (m.getElapsedTimeSinceLastDelivery().toMillis() >= idleMs) {
                    stale.add(m.getId());
                }
            }
            if (stale.isEmpty()) return;

            // claim() re-checks the idle time inside Redis, so a message that
            // was just acked or re-delivered is not taken twice
            List<MapRecord<String, Object, Object>> claimed = redis.opsForStream().claim(
                    streamKey, group, recoveryConsumer, Duration.ofMillis(idleMs),
                    stale.toArray(new RecordId[0]));
            if (claimed == null || claimed.isEmpty()) return;

            log.warn("Recovered {} stuck message(s)", claimed.size());
            for (MapRecord<String, Object, Object> record : claimed) {
                UUID jobId = UUID.fromString(record.getValue().get("jobId").toString());
                if (processor.abandonIfExhausted(jobId)) {
                    log.error("Job {} exhausted its attempts by crashing workers; dead-lettering", jobId);
                    jobQueue.deadLetter(jobId, "Worker crashed or timed out on every attempt");
                    redis.opsForStream().acknowledge(streamKey, group, record.getId());
                } else {
                    worker.handle(record);
                }
            }
        } catch (Exception e) {
            log.error("Recovery pass failed", e);
        }
    }
}