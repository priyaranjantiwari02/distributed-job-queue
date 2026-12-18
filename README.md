# Distributed Job Queue

A distributed background job system built with **Java 21, Spring Boot, Redis Streams and PostgreSQL**. Applications submit jobs through a REST API, and independent worker containers process them asynchronously with retries, exponential backoff, a dead letter queue and crash recovery.

The design goal is **at-least-once delivery**: a job may run more than once after a failure, so handlers are written to be idempotent instead of pretending every job runs exactly once.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /api/jobs| A[API server]
    A -->|1. insert PENDING| P[(PostgreSQL)]
    A -->|2. enqueue after commit| R[(Redis Stream)]
    R -->|XREADGROUP| W1[Worker 1]
    R -->|XREADGROUP| W2[Worker 2]
    R -->|XREADGROUP| W3[Worker N]
    W1 & W2 & W3 -->|status, attempts, result| P
    W1 & W2 & W3 -->|dead jobs| D[(DLQ stream)]
    W1 & W2 & W3 -->|metrics| M[Prometheus]
```

| Component | Role |
|---|---|
| API server | Validates requests, stores the job, enqueues its id after the transaction commits |
| PostgreSQL | Durable record of every job: status, attempts, result, retry schedule |
| Redis Streams | Delivery. A consumer group shares work between workers and tracks unacknowledged messages |
| Workers | Read from the stream, run the handler, write the final status, then acknowledge |
| Prometheus + Micrometer | Throughput, processing time, retries, dead jobs, backlog |

**Postgres is the source of truth. Redis only moves work around.** The stream holds only job ids, never payloads, so there is one copy of the data to keep correct.

### Job lifecycle

```
PENDING -> PROCESSING -> COMPLETED
                |
                +-> RETRY_WAIT -> PENDING   (attempts left, backoff applied)
                |
                +-> FAILED + dead letter queue   (attempts exhausted)
```

`CANCELLED` exists as a status but there is no cancel endpoint yet.

## Reliability design

| Problem | How it is handled |
|---|---|
| Worker reads an id before the row is visible | The id is enqueued in `afterCommit`, never inside the transaction |
| Redis is down at submit time | The API still returns 201. The job stays `PENDING` in Postgres and the sweeper re-enqueues it |
| Worker crashes mid-job | The message stays pending in Redis. `RecoveryTask` claims messages idle longer than the threshold and re-runs them |
| A job crashes the JVM every time | `attempts` increments on every delivery. Once exhausted, the job is marked `FAILED` and dead-lettered |
| Handler throws | Status becomes `RETRY_WAIT` with exponential backoff plus jitter, or `FAILED` and the DLQ when attempts run out |
| Several retry promoters running | `SELECT ... FOR UPDATE SKIP LOCKED` stops two of them taking the same row |
| Deploy or normal shutdown | Graceful shutdown: no new jobs are read, in-flight jobs finish (up to 30 s), then the process exits |
| Stream growing forever | Finished messages are `XDEL`ed after the ack, so stream length means "unfinished work" |

**Ack order:** a worker acknowledges only after the final status is written to Postgres. The other order loses jobs on a crash. This order can duplicate a job instead, which is the at-least-once trade-off.

## Tech stack

Java 21, Spring Boot 4, Spring Data JPA, Spring Data Redis (Lettuce), Flyway, PostgreSQL 16, Redis 7 (AOF enabled), Micrometer, Prometheus, Docker Compose.

## Project layout

```
src/main/java/com/jobqueue/
  config/       StreamInitializer, SchedulingConfig
  controller/   JobController
  dto/          CreateJobRequest, JobResponse, SubmitJobResponse
  entity/       Job, JobStatus
  exception/    JobNotFoundException, GlobalExceptionHandler
  queue/        JobQueue (enqueue, dead letter)
  repository/   JobRepository
  service/      JobService
  worker/       JobWorker, JobProcessor, RecoveryTask, RetryPromoter,
                PendingSweeper, JobMetrics, JobHandler and handlers
src/main/resources/db/migration/   Flyway migrations
bench.py                           load test script
docker-compose.yml, Dockerfile, prometheus.yml
```

## Run it

Requirements: Docker Desktop. Java 21 and Maven are only needed for local development.

```bash
docker compose up -d --build --scale worker=3
docker compose ps
```

One image runs in two roles, chosen by `JOBQUEUE_WORKER_ENABLED`:

- `api`: HTTP only, port 8080
- `worker`: consumes jobs. Scale it with `--scale worker=N`

Prometheus is at http://localhost:9090.

The database password (`jobqueue`) in `docker-compose.yml` and `application.yml` is for local development only.

### Local development without containers

```bash
docker compose up -d postgres redis
./mvnw spring-boot:run
```

Do not run this while the `api` container is up, because both use port 8080.

### Tests

The existing test loads the full Spring context, so it needs a live database and Redis. Start them first:

```bash
docker compose up -d postgres redis
./mvnw test
```

## API

| Method | Endpoint | Purpose |
|---|---|---|
| POST | `/api/jobs` | Submit a job (returns 201) |
| GET | `/api/jobs/{id}` | Get job status and result |
| GET | `/api/jobs?status=&page=&size=` | List jobs (size capped at 100) |
| GET | `/actuator/health` | Health |
| GET | `/actuator/prometheus` | Metrics |

```bash
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"EMAIL","payload":{"to":"user@example.com","subject":"Welcome"},"priority":5,"maxAttempts":3}'
```

```json
{ "jobId": "3f2b8c1e-...", "status": "PENDING", "message": "Job submitted successfully" }
```

Validation errors return 400 and an unknown id returns 404, both as `application/problem+json`.

### Built-in job types

| Type | Behaviour |
|---|---|
| `EMAIL` | Logs and sleeps 1 s (simulated work) |
| `FLAKY` | Fails until attempt `failUntilAttempt`, for testing retries |
| `SLOW` | Sleeps 60 s on attempt 1, for testing crash recovery |
| `NOOP` | Returns immediately, for measuring queue overhead |

Add a type by implementing `JobHandler` and annotating it with `@Component`.

## Configuration

Defaults are in `application.yml` under `jobqueue:`. Any value can be overridden with an environment variable, for example `JOBQUEUE_WORKER_CONCURRENCY=8`.

| Property | Default | Meaning |
|---|---|---|
| `worker.concurrency` | 4 | Consumer threads per worker container |
| `retry.base-delay-ms` / `max-delay-ms` | 2000 / 60000 | Backoff: `base * 2^(attempt-1)`, capped, with jitter |
| `recovery.idle-ms` | 30000 | A pending message idle this long is considered abandoned. Must exceed your slowest job |
| `sweeper.min-age-seconds` | 60 | Age before a `PENDING` job is re-enqueued |

## Metrics

`jobqueue_jobs_submitted_total`, `_completed_total`, `_retried_total`, `_dead_total`, `jobqueue_jobs_processing_seconds` (histogram), `jobqueue_stream_length`, `jobqueue_dlq_length`.

```
sum(rate(jobqueue_jobs_completed_total[1m]))
max(jobqueue_stream_length)
histogram_quantile(0.95, sum(rate(jobqueue_jobs_processing_seconds_bucket[5m])) by (le))
```

Use `max` for the stream length (every instance reports the same value) and `sum` for counters.

## Benchmarks

Run on a single MacBook Air with everything (API, Postgres, Redis, Prometheus and all workers) sharing one machine and one Docker VM. Treat these as relative numbers. Workers ran 8 threads each, and the sweeper was disabled for the runs.

```bash
python3 bench.py 10000                  # instant NOOP jobs
python3 bench.py 1000 --type EMAIL      # 1 second of work per job
```

`bench.py` truncates the `jobs` table at the start of each run. Latency is created-to-completed, so it includes time spent waiting in the queue.

### Instant jobs (NOOP, 10,000 jobs)

| Workers | Accepted/s | End to end | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 1 | 2,104 | 1,388 jobs/s | 2.41 s | 2.48 s | 2.52 s |
| 3 | 1,204 | 898 jobs/s | 1.95 s | 2.35 s | 2.60 s |
| 6 | 498 | 490 jobs/s | 0.84 s | 1.65 s | 1.77 s |

Throughput fell as workers were added. With no real work per job, the limit is the shared machine and Postgres (three transactions per job), and extra worker JVMs take CPU from the API and database. The lower latency at 6 workers only reflects slower arrivals, not a faster system.

### Slow jobs (EMAIL, 1,000 jobs, 1 s each)

| Workers | Threads | End to end | Total time | p95 | Speedup |
|---|---|---|---|---|---|
| 1 | 8 | 8 jobs/s | 127.2 s | 120.5 s | 1.0x |
| 3 | 24 | 23 jobs/s | 43.8 s | 40.9 s | 2.9x |
| 6 | 48 | 43 jobs/s | 23.3 s | 21.1 s | 5.5x |

Near-linear scaling: throughput is `workers x threads / seconds per job`, and latency is queue wait, which falls as workers are added.

**Takeaway:** workers scale throughput when jobs are slow. When jobs are instant, the shared database and machine are the ceiling.

## Known limitations

- **Priority is stored but not used.** Redis Streams has no built-in priority. The planned approach is one stream per priority level, polled in order.
- **`DELETE /api/jobs/{id}`, `POST /api/jobs/{id}/retry` and `GET /api/workers` are not implemented.**
- **No `job_attempts` history table.** Only the latest error is kept on the job row.
- **Duplicate execution is possible.** A job that runs longer than `recovery.idle-ms` is claimed by recovery while still running. The sweeper can also enqueue a job already in the stream if the backlog exceeds its age threshold. Handlers must be idempotent. A conditional `PENDING -> PROCESSING` update would close the second gap.
- **Dual write window.** A crash between the Postgres commit and the Redis enqueue leaves a `PENDING` job until the sweeper finds it. The outbox pattern would remove the window.
- **Single scheduler thread.** A long recovered job delays the retry promoter. A dedicated scheduler pool would fix this.
- **Finished stream entries are deleted.** Redis keeps no history of completed jobs. Postgres is the audit trail.

## Possible improvements

1. Read several messages per `XREADGROUP` and batch status updates, to raise throughput for fast jobs.
2. Per-priority streams.
3. Transactional outbox instead of enqueue-after-commit plus sweeper.
4. A `job_attempts` table and the missing endpoints.
5. Run Postgres on its own host and tune the connection pool.
6. Integration tests with Testcontainers.

## Design decisions

1. **Why Redis Streams instead of a List?** Consumer groups, acknowledgements, a pending list and reclaim. A List forgets an item once it is popped, so a crashing worker loses the job.
2. **Why both Redis and Postgres?** Redis distributes work quickly. Postgres is the durable record and holds the retry schedule, so a Redis loss cannot lose job state.
3. **Why enqueue after commit?** Otherwise a worker can read the id before the row exists.
4. **Why ack after the final status write?** A possible duplicate is better than a lost job.
5. **Why jitter on backoff?** So a burst of failures does not retry at the same instant.
6. **Why `SKIP LOCKED`?** Several promoters can run without picking the same rows or blocking each other.
7. **Why UUID ids and JSONB payloads?** UUIDs can be generated by any API instance and cannot be guessed. JSONB stores flexible payloads and can be indexed.
8. **Why does `idle-ms` have to exceed the slowest job?** Otherwise recovery steals work from a live worker and the job runs twice.
9. **Why `stop_grace_period: 40s`?** Docker's 10 s default would kill a worker mid-shutdown and turn every deploy into a crash.