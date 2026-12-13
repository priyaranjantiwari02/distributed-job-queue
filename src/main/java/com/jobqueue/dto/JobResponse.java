package com.jobqueue.dto;

import com.jobqueue.entity.Job;
import com.jobqueue.entity.JobStatus;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record JobResponse(
        UUID id,
        String type,
        Map<String, Object> payload,
        JobStatus status,
        int priority,
        int attempts,
        int maxAttempts,
        Map<String, Object> result,
        String errorMessage,
        Instant createdAt,
        Instant updatedAt
) {
    public static JobResponse from(Job j) {
        return new JobResponse(j.getId(), j.getType(), j.getPayload(), j.getStatus(),
                j.getPriority(), j.getAttempts(), j.getMaxAttempts(), j.getResult(),
                j.getErrorMessage(), j.getCreatedAt(), j.getUpdatedAt());
    }
}