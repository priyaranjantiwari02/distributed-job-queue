package com.jobqueue.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class StreamInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(StreamInitializer.class);

    private final StringRedisTemplate redis;
    private final String streamKey;
    private final String group;

    public StreamInitializer(StringRedisTemplate redis,
                             @Value("${jobqueue.stream-key}") String streamKey,
                             @Value("${jobqueue.consumer-group}") String group) {
        this.redis = redis;
        this.streamKey = streamKey;
        this.group = group;
    }

    @Override
    public void run(ApplicationArguments args) {
        try {
            redis.opsForStream().createGroup(streamKey, ReadOffset.from("0"), group);
            log.info("Created consumer group '{}' on stream '{}'", group, streamKey);
        } catch (Exception e) {
            if (isBusyGroup(e)) {
                log.info("Consumer group '{}' already exists", group);
            } else {
                throw e;
            }
        }
    }

    private boolean isBusyGroup(Throwable t) {
        while (t != null) {
            if (t.getMessage() != null && t.getMessage().contains("BUSYGROUP")) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }
}