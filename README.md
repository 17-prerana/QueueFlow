# QueueFlow

QueueFlow is a persistent background job processing platform built with TypeScript, Node.js, Fastify, PostgreSQL, and Docker. It accepts jobs over HTTP, processes them with bounded worker concurrency, and retains job state durably in PostgreSQL.

## Why QueueFlow?

Application requests often need to trigger work that should not delay the caller: sending an email, generating a report, or calling another service. QueueFlow separates job submission from job execution while preserving the state needed to retry failures, recover work after a worker interruption, and inspect the result later.

## Technology stack

| Layer | Technology |
| --- | --- |
| Runtime | Node.js 22 in the production image |
| Language | TypeScript |
| HTTP API | Fastify |
| Persistence | PostgreSQL 17 via `pg` |
| Worker | In-process bounded-concurrency worker |
| Deployment | Docker and Docker Compose |
| Tests | Node.js test runner through `tsx` |

## Architecture

```mermaid
flowchart LR
    Client[HTTP client] --> API[Fastify REST API]
    API --> Store[(PostgreSQL jobs table)]
    API --> Enqueue[Queue enqueue]
    Enqueue --> Store
    Worker[QueueFlow worker] -->|claim queued or expired jobs| Store
    Worker -->|FOR UPDATE SKIP LOCKED| Store
    Worker --> Registry[Handler registry]
    Registry --> Email[send-email test handler]
    Worker -->|complete, retry, or fail| Store
    subgraph Compose[Docker Compose]
        API
        Worker
        Store
    end
```

The application and worker run in the same Node.js process. PostgreSQL is the durable source of job state. In Docker Compose, the application waits for PostgreSQL health readiness, applies the migration at startup, and then starts the compiled application.

## Job lifecycle

1. A client submits a job to `POST /jobs`.
2. QueueFlow stores it as `queued` with an attempt limit.
3. A worker claims eligible jobs atomically using PostgreSQL row locking and marks them `processing`.
4. The registered handler runs with bounded concurrency.
5. Successful work becomes `completed`.
6. Handler errors are recorded in `lastError`; eligible jobs are returned to `queued` with exponential backoff until `maxAttempts` is reached.
7. A job that exhausts its attempts becomes `failed`.
8. Processing jobs have a worker lease (`locked_by` and `locked_until`). Another worker can reclaim a job after its lease expires.

Unknown job names fail with a `No handler registered` error. The built-in `send-email` handler validates `to` and `subject` and simulates processing; it does not send a real email.

## Implemented features

- REST submission, retrieval, and listing of jobs.
- Job states: `queued`, `processing`, `completed`, and `failed`.
- PostgreSQL-backed durable storage.
- Bounded worker concurrency.
- Handler registry for job types.
- Validating `send-email` test handler.
- Automatic retries with exponential backoff.
- Configurable retry base delay for test scenarios; production default is 100 ms.
- Maximum-attempt enforcement and persisted error messages.
- Atomic claims using `FOR UPDATE SKIP LOCKED`.
- Worker leases and expired-lease recovery.
- Ownership checks when completing, retrying, or failing a job.
- Graceful shutdown that drains in-flight work.
- Docker production image and Docker Compose deployment.
- Ordered startup migrations, currently `migrations/001_create_jobs.sql` and `migrations/002_operational_features.sql`.
- Unit and PostgreSQL integration test coverage.

## Prerequisites

For local development, install:

- Node.js 22 or a compatible current Node.js release.
- npm.
- PostgreSQL, or Docker Desktop with Docker Compose.

## Local setup

Install dependencies:

```bash
npm ci
```

Set the environment variables in your shell. `.env.example` documents the expected values, but the application does not load `.env` files automatically.

PowerShell:

```powershell
$env:DATABASE_URL = "postgres://queueflow:change-me-local@localhost:5432/queueflow"
$env:HOST = "0.0.0.0"
$env:PORT = "3000"
```

Apply the schema to the selected database before starting locally:

```bash
psql "$DATABASE_URL" -f migrations/001_create_jobs.sql
```

Start QueueFlow:

```bash
npm start
```

For development with file watching:

```bash
npm run dev
```

## Docker Compose

Docker Compose starts two services:

- `postgres`: PostgreSQL 17 with a persistent named volume and a `pg_isready` healthcheck.
- `app`: the production QueueFlow image, configured to wait for PostgreSQL health readiness.

The application entrypoint applies the SQL migration on startup. This also makes startup reliable when the named volume already exists.

Start the stack:

```bash
docker compose up --build -d
```

Inspect logs:

```bash
docker compose logs -f app
docker compose ps
```

Stop the services while preserving PostgreSQL data:

```bash
docker compose down
```

To remove the database volume as well, use `docker compose down -v`. This deletes persisted job data.

## Configuration

The repository includes [.env.example](.env.example) with non-secret local-development values:

| Variable | Purpose |
| --- | --- |
| `POSTGRES_DB` | PostgreSQL database name used by Compose |
| `POSTGRES_USER` | PostgreSQL user used by Compose |
| `POSTGRES_PASSWORD` | PostgreSQL password used by Compose; replace the example value outside local development |
| `DATABASE_URL` | PostgreSQL connection string used by QueueFlow |
| `PORT` | HTTP port; defaults to `3000` |
| `HOST` | HTTP bind address; defaults to `0.0.0.0` in the server entrypoint |
| `WORKER_CONCURRENCY` | Maximum jobs processed concurrently; defaults to `4` |
| `RATE_LIMIT_MAX` | Requests allowed per client per rate window; defaults to `100` |
| `RATE_LIMIT_WINDOW_MS` | Rate-limit window in milliseconds; defaults to `60000` |

`DATABASE_URL` is required when the application creates its PostgreSQL store. `PORT` defaults to `3000` and must be an integer from 1 through 65535 when supplied. `HOST` defaults to `0.0.0.0` and must be non-empty when supplied. QueueFlow validates these values before starting the production worker or HTTP server. Inside Compose, `DATABASE_URL` uses the service hostname `postgres`; for a locally running Node process, it normally uses `localhost`.

## REST API

### `GET /health`

Returns the service health response.

```bash
curl http://localhost:3000/health
```

```json
{
  "status": "healthy",
  "project": "QueueFlow"
}
```

### `GET /ready`

Returns the current readiness response.

```bash
curl http://localhost:3000/ready
```

```json
{
  "status": "ready"
}
```

### `POST /jobs`

Creates a job. `name` is required. `payload` defaults to `{}` and `maxAttempts` defaults to `3`; when supplied, `maxAttempts` must be an integer from 1 through 10.

```bash
curl -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "send-email",
    "payload": {
      "to": "developer@example.com",
      "subject": "QueueFlow test message"
    },
    "maxAttempts": 3
  }'
```

Response: `201 Created`.

```json
{
  "job": {
    "id": "7c8f3d9b-4b55-4b9e-a1b5-9d1c8b7d2c10",
    "name": "send-email",
    "payload": {
      "to": "developer@example.com",
      "subject": "QueueFlow test message"
    },
    "status": "queued",
    "attempts": 0,
    "maxAttempts": 3,
    "createdAt": "2026-12-08T10:00:00.000Z"
  }
}
```

The response reflects the job at submission time. Retrieve the job to observe later processing state.

### `GET /jobs/:id`

Returns a job by ID, or `404` when the job does not exist.

```bash
curl http://localhost:3000/jobs/7c8f3d9b-4b55-4b9e-a1b5-9d1c8b7d2c10
```

```json
{
  "job": {
    "id": "7c8f3d9b-4b55-4b9e-a1b5-9d1c8b7d2c10",
    "name": "send-email",
    "payload": {
      "to": "developer@example.com",
      "subject": "QueueFlow test message"
    },
    "status": "completed",
    "attempts": 1,
    "maxAttempts": 3,
    "createdAt": "2026-12-08T10:00:00.000Z",
    "startedAt": "2026-12-08T10:00:00.020Z",
    "completedAt": "2026-12-08T10:00:00.025Z"
  }
}
```

### `GET /jobs`

Lists jobs, newest first. Optional query parameters:

| Parameter | Values | Default |
| --- | --- | --- |
| `status` | `queued`, `processing`, `completed`, `failed` | all statuses |
| `limit` | integer from 1 through 100 | `50` |

```bash
curl "http://localhost:3000/jobs?status=failed&limit=20"
```

```json
{
  "total": 1,
  "jobs": [
    {
      "id": "7c8f3d9b-4b55-4b9e-a1b5-9d1c8b7d2c10",
      "name": "send-email",
      "payload": {
        "to": "developer@example.com",
        "subject": "QueueFlow test message"
      },
      "status": "failed",
      "attempts": 3,
      "maxAttempts": 3,
      "createdAt": "2026-12-08T10:00:00.000Z",
      "startedAt": "2026-12-08T10:00:00.020Z",
      "failedAt": "2026-12-08T10:00:00.500Z",
      "lastError": "temporary downstream failure"
    }
  ]
}
```

Internal scheduling and lease fields are intentionally not exposed by the REST responses.

### Additional operational endpoints

- `POST /jobs/:id/cancel` safely cancels queued or processing work. Completion is guarded by job state, so a cancellation race cannot turn the job back into `completed`.
- `GET /jobs/dead-letter` lists jobs that exhausted their retry attempts. These jobs retain `status: "failed"` for compatibility and include `deadLetteredAt`.
- `GET /metrics` returns in-process worker counters such as submitted, claimed, completed, retried, failed, cancelled, dead-lettered, active, and worker-error counts.

`GET /ready` checks PostgreSQL connectivity and returns `503` with `DATABASE_NOT_READY` when the database is unavailable. Responses include a request ID; clients may provide one through the `x-request-id` header.

## Verification commands

Run the complete test command:

```bash
npm.cmd test
```

The PostgreSQL integration tests run when `DATABASE_URL` is set; otherwise they are skipped by the test file. To run with PostgreSQL configured in PowerShell:

```powershell
$env:DATABASE_URL = "postgres://queueflow:change-me-local@localhost:5432/queueflow"
$env:WORKER_CONCURRENCY = "4"
$env:RATE_LIMIT_MAX = "100"
$env:RATE_LIMIT_WINDOW_MS = "60000"
npm.cmd test
```

Run TypeScript typechecking:

```bash
npm.cmd run typecheck
```

Build the production JavaScript output:

```bash
npm.cmd run build
```

## Roadmap

The following items are planned possibilities, not currently implemented features:

- Authentication and authorization for API clients.
- Additional production handlers and external service integrations.
- Dead-letter queue and administrative replay workflows.
- Metrics, tracing, and operational dashboards.
- A versioned migration framework for schema evolution.
- Rate limits, pagination, and richer job search capabilities.
- Horizontal worker deployment guidance and operational configuration.

## Closing

QueueFlow is a focused example of durable background processing: a small HTTP surface, PostgreSQL-backed state, explicit worker ownership, retries, lease recovery, and containerized deployment. Its structure is intentionally straightforward so the reliability mechanisms remain visible and easy to extend.
