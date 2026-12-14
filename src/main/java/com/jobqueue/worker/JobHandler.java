package com.jobqueue.worker;

import com.jobqueue.entity.Job;

import java.util.Map;

public interface JobHandler {
    String type();
    Map<String, Object> execute(Job job) throws Exception;
}