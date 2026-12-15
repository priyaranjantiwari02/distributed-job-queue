package com.jobqueue.queue;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

@Component
public class JobQueue {

    private final StringRedisTemplate redis;
    private final String streamKey;
    private final String dlqKey;

    public JobQueue(StringRedisTemplate redis,
            @Value("${jobqueue.stream-key}") String streamKey,
            @Value("${jobqueue.dlq-key}") String dlqKey) {
        this.redis = redis;
        this.streamKey = streamKey;
        this.dlqKey = dlqKey;
    }

    public void deadLetter(UUID jobId, String error) {
        redis.opsForStream().add(StreamRecords
                .string(Map.of("jobId", jobId.toString(), "error", error == null ? "" : error))
                .withStreamKey(dlqKey));
    }

    public String enqueue(UUID jobId) {
        MapRecord<String, String, String> record = StreamRecords
                .string(Map.of("jobId", jobId.toString()))
                .withStreamKey(streamKey);
        RecordId id = redis.opsForStream().add(record);
        return id == null ? null : id.getValue();
    }
}