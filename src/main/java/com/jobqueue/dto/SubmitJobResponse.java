package com.jobqueue.dto;

import java.util.UUID;

public record SubmitJobResponse(UUID jobId, String status, String message) {}