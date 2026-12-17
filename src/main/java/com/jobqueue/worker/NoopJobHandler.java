package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class NoopJobHandler implements JobHandler {
    @Override
    public String type() { return "NOOP"; }

    @Override
    public Map<String, Object> execute(Job job) {
        return Map.of("ok", true);
    }
}