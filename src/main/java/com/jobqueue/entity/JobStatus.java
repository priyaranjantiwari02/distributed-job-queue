package com.jobqueue.entity;

public enum JobStatus {
    PENDING,
    PROCESSING,
    COMPLETED,
    FAILED,
    RETRY_WAIT,
    CANCELLED
}