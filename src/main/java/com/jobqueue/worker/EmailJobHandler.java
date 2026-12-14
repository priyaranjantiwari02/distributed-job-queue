package com.jobqueue.worker;

import com.jobqueue.entity.Job;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class EmailJobHandler implements JobHandler {

    private static final Logger log = LoggerFactory.getLogger(EmailJobHandler.class);

    @Override
    public String type() {
        return "EMAIL";
    }

    @Override
    public Map<String, Object> execute(Job job) throws Exception {
        log.info("Sending email to {} (job {})", job.getPayload().get("to"), job.getId());
        Thread.sleep(1000); // simulate work
        return Map.of("sent", true);
    }
}