package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class FlakyJobHandler implements JobHandler {

    @Override
    public String type() {
        return "FLAKY";
    }

    @Override
    public Map<String, Object> execute(Job job) throws Exception {
        int failUntil = ((Number) job.getPayload().getOrDefault("failUntilAttempt", 2)).intValue();
        if (job.getAttempts() < failUntil) {
            throw new RuntimeException("Simulated failure on attempt " + job.getAttempts());
        }
        return Map.of("recoveredOnAttempt", job.getAttempts());
    }
}