package com.jobqueue.worker;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class JobMetrics {

    public final Counter submitted;
    public final Counter completed;
    public final Counter retried;
    public final Counter dead;
    public final Timer processing;

    public JobMetrics(MeterRegistry registry, StringRedisTemplate redis,
                      @Value("${jobqueue.stream-key}") String streamKey,
                      @Value("${jobqueue.dlq-key}") String dlqKey) {
        submitted = Counter.builder("jobqueue.jobs.submitted").register(registry);
        completed = Counter.builder("jobqueue.jobs.completed").register(registry);
        retried = Counter.builder("jobqueue.jobs.retried").register(registry);
        dead = Counter.builder("jobqueue.jobs.dead").register(registry);
        processing = Timer.builder("jobqueue.jobs.processing")
                .publishPercentileHistogram().register(registry);

        Gauge.builder("jobqueue.stream.length", () -> length(redis, streamKey)).register(registry);
        Gauge.builder("jobqueue.dlq.length", () -> length(redis, dlqKey)).register(registry);
    }

    private static double length(StringRedisTemplate redis, String key) {
        try {
            Long n = redis.opsForStream().size(key);
            return n == null ? 0 : n;
        } catch (Exception e) {
            return Double.NaN; // Redis unreachable: report "unknown" rather than a fake 0
        }
    }
}