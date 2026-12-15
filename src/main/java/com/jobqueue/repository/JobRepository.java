package com.jobqueue.repository;

import com.jobqueue.entity.Job;
import com.jobqueue.entity.JobStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import java.util.List;

public interface JobRepository extends JpaRepository<Job, UUID> {
    Page<Job> findByStatus(JobStatus status, Pageable pageable);

    @Query(value = "SELECT * FROM jobs WHERE status = 'RETRY_WAIT' AND next_run_at <= now() " +
            "ORDER BY next_run_at LIMIT :limit FOR UPDATE SKIP LOCKED", nativeQuery = true)
    List<Job> lockDueRetries(@Param("limit") int limit);

    @Query(value = "SELECT * FROM jobs WHERE status = 'PENDING' " +
            "AND updated_at < now() - (:ageSeconds * interval '1 second') " +
            "ORDER BY updated_at LIMIT :limit FOR UPDATE SKIP LOCKED", nativeQuery = true)
    List<Job> lockStalePending(@Param("ageSeconds") long ageSeconds, @Param("limit") int limit);
}
