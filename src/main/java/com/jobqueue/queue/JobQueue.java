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

    public JobQueue(StringRedisTemplate redis,
                    @Value("${jobqueue.stream-key}") String streamKey) {
        this.redis = redis;
        this.streamKey = streamKey;
    }

    public String enqueue(UUID jobId) {
        MapRecord<String, String, String> record = StreamRecords
                .string(Map.of("jobId", jobId.toString()))
                .withStreamKey(streamKey);
        RecordId id = redis.opsForStream().add(record);
        return id == null ? null : id.getValue();
    }
}