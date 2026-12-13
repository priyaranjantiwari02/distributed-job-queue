package com.jobqueue.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.Map;

public record CreateJobRequest(
        @NotBlank @Size(max = 100) String type,
        @NotNull Map<String, Object> payload,
        @Min(1) @Max(10) Integer priority,
        @Min(1) @Max(10) Integer maxAttempts
) {}