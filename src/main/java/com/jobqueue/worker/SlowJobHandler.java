package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class SlowJobHandler implements JobHandler {

    @Override
    public String type() {
        return "SLOW";
    }

    @Override
    public Map<String, Object> execute(Job job) throws Exception {
        if (job.getAttempts() == 1) {
            Thread.sleep(60_000); // long enough to kill the app mid-job
        }
        return Map.of("finishedOnAttempt", job.getAttempts());
    }
}