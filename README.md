# Task Forge

Task Forge is a Rust-based centralized task distribution system. It accepts tasks through an HTTP API, persists them in PostgreSQL, and distributes them to asynchronous workers through RabbitMQ.

The project includes a batching pipeline built with Tokio `mpsc::channel`, Prometheus metrics, Docker Compose development infrastructure, and Kubernetes deployment manifests.

## Features

- HTTP API built with Axum.
- Automatic PostgreSQL migrations at startup.
- Centralized task distribution through RabbitMQ.
- In-memory request batching with Tokio `mpsc::channel`.
- `email_worker` and `task_forge` consumers with configurable concurrency.
- Worker retry support with a dead-letter task state.
- Health endpoint at `/health`.
- Prometheus metrics at `/metrics`.
- Local development with Docker Compose.
- Kubernetes deployment with Kustomize.
- Node.js integration tests and k6 load-test scenarios.

## Architecture

The application runs the HTTP API, batch writers, and RabbitMQ consumers in one Rust process per replica. PostgreSQL stores task state; RabbitMQ routes work between handlers. PgBouncer pools application database connections, while startup migrations use a separate direct PostgreSQL connection.

```mermaid
flowchart TD
    Client["Client / k6"] --> API["Axum HTTP API"]
    subgraph App["Rust application replica"]
        API -->|"POST /task/create"| Pipeline["TaskUsecase create pipeline<br/>10,000-command bounded channel<br/>Collect up to 1,000 commands or 10 ms"]
        Pipeline -->|"Concurrent repository calls"| Repository["TaskRepoImpl batch writer<br/>10,000-command bounded channel<br/>Collect up to 1,000 inserts or 10 ms"]
        API -->|"POST /task/create-db"| Repository
        Email["EmailWorker<br/>Publishes follow-up; no email delivery"]
        Task["TaskWorker<br/>Retry state update; mark Success or Dlq"]
    end
    Repository -->|"SQLx: one INSERT per repository batch"| Pool["PgBouncer: transaction pooling"]
    API -->|"GET detail / PUT status"| Pool
    Task -->|"Read task / update status and retry count"| Pool
    Pool --> DB[("PostgreSQL")]
    Pipeline -->|"After insert: publish each task"| Exchange["RabbitMQ direct exchange: task_forge"]
    Exchange -->|"email_route"| EQ["email_jobs queue"]
    EQ --> Email
    Email -->|"task_forge_route"| Exchange
    Exchange -->|"task_forge_route"| TQ["task_forge_jobs queue"]
    TQ --> Task
    Prometheus["Prometheus"] -->|"Scrape /metrics"| API
    Prometheus -->|"Scrape kubelet /metrics/resource via Kubernetes API"| Kubelet["Pod CPU and memory metrics"]
    Grafana["Grafana dashboards"] -->|"PromQL queries"| Prometheus
```

### Request and worker lifecycle

1. Axum validates the create body. `TaskUsecase` resolves the public worker name to a routing key before enqueuing `/task/create` requests.
2. The use-case pipeline collects requests, then submits concurrent repository calls. The repository has its own collection window and writes each repository batch using one SQL statement with `unnest` and `WITH ORDINALITY`.
3. After all repository calls in that pipeline batch return, the pipeline publishes successful inserts one at a time. Each request waits on its own `oneshot` response and receives HTTP 200 with its ID after its publish call returns. Broker confirmation and worker completion are not awaited.
4. An `email_worker` request reaches `email_jobs`. `EmailWorker` publishes a follow-up containing the same task ID to `task_forge_jobs`.
5. `TaskWorker` loads the row, skips tasks no longer in `Queue`, and updates the task to `Success` on successful processing or `Dlq` after its retry helper is exhausted. Consumers acknowledge successful handlers and requeue handler failures.

`/task/create-db` bypasses the use-case publishing pipeline and uses the repository batch writer directly. Detail and status updates use the repository without the insert queues. Each bounded queue applies backpressure when full; it does not impose a global bound on pending HTTP requests. Both collection windows can contribute to request latency, and each replica has its own queues and shared API/worker database pool.

### Code organization

| Layer | Location | Responsibility |
| --- | --- | --- |
| HTTP | `src/presentation/http/` | Routes, request validation, JSON responses |
| Application | `src/application/usecases/` | Create pipeline, worker routing, task operations |
| Domain | `src/domain/` | Task entities, status values, repository interface |
| Infrastructure | `src/infra/` | PostgreSQL batch inserts and RabbitMQ publishing/consuming |
| Worker contracts | `src/core/` | Publisher, consumer registry, worker payload and handler traits |
| Handlers | `src/workers/` | Email follow-up and task status processing |
| Composition | `src/boostrap.rs` | Migrations, shared dependencies, HTTP server, consumer startup |
| Monitoring | `src/metrics.rs`, `k8s/monitoring.yaml`, `k8s/task-forge-dashboard.json` | HTTP metrics, kubelet scraping, Grafana panels |

The architecture has no transactional outbox or idempotency key. An insert can succeed before publishing fails, and repeating a create request can create another row. The included email and task handlers are demonstration processing; they do not send email or invoke the stored webhook URL. See [Workers and delivery](#workers-and-delivery) for routing and delivery limits.

## Batching with `mpsc::channel`

The batching pipeline is implemented in `TaskUsecase::new`:

1. The API sends a `CreatePipelineCommand` to a bounded Tokio `mpsc::channel`.
2. The channel capacity is `10,000` commands.
3. A background writer waits for the first command.
4. It collects more commands until either:
   - `1,000` commands are collected; or
   - the `10 ms` collection window expires.
5. The collected tasks are inserted into PostgreSQL.
6. Each successful insert returns its own task ID.
7. A RabbitMQ message is published for every successfully inserted task.
8. The corresponding HTTP request receives the task ID through a `oneshot` response channel.

The relevant configuration constants are:

```rust
const CREATE_PIPELINE_QUEUE_CAPACITY: usize = 10_000;
const CREATE_PIPELINE_BATCH_SIZE: usize = 1_000;
const CREATE_PIPELINE_BATCH_WAIT: Duration = Duration::from_millis(10);
```

### Why this approach is useful

- The HTTP layer does not open and execute a database write for every request independently.
- Short traffic bursts can be grouped into fewer database operations.
- The bounded channel prevents unlimited memory growth.
- `oneshot` response channels preserve the result for each individual request.
- `FOR ORDINALITY` keeps returned database IDs aligned with the original request order.
- The writer can be scaled horizontally by running multiple application pods.

### Important delivery behavior

The current pipeline performs database insertion before RabbitMQ publishing. Therefore, the system should be monitored for the failure case where a database insert succeeds but publishing fails. A durable production-grade outbox can extend this design by inserting the task and an `outbox_events` row in the same PostgreSQL transaction, then letting a separate dispatcher publish and mark events as delivered.

## Technology

- Rust 2024 edition
- Tokio and Axum
- PostgreSQL
- RabbitMQ
- SQLx
- Prometheus
- Docker / Docker Compose
- Kubernetes / Kustomize

## Requirements

- Rust stable and Cargo
- Docker and Docker Compose
- Node.js 18 or newer for integration tests
- k6 for load testing

## Run with Docker Compose

Start the complete local stack:

```bash
docker compose up --build
```

Available services:

| Service | URL / Port | Description |
| --- | --- | --- |
| Task Forge | `http://localhost:8080` | HTTP API |
| PostgreSQL | `localhost:5432` | Task database |
| PgBouncer | `localhost:6432` | PostgreSQL connection pool |
| RabbitMQ AMQP | `localhost:5673` | Message broker |
| RabbitMQ Management | `http://localhost:15673` | User/password: `task_forge` |
| Prometheus | `http://localhost:9090` | Metrics server |

Verify the application:

```bash
curl http://localhost:8080/health
```

Expected response:

```text
ok
```

Stop the services:

```bash
docker compose down
```

Use `docker compose down -v` when the database volume should also be removed.

## Run locally

Start the dependencies using the separate dependency stack (do not run both Compose stacks together because their host ports overlap):

```bash
docker compose -f docker-compose.dependencies.yaml up -d
```

Copy the environment configuration:

```bash
cp .env.example .env
```

The example database URLs match this dependency stack: PgBouncer on port `6432` and direct PostgreSQL on `15432`. In `.env`, change the RabbitMQ URL to use the exposed host port `5673`:

```dotenv
RABBIT_MQ_URL=amqp://task_forge:change-me-rabbitmq-password@localhost:5673/task_forge
```

Then run:

```bash
cargo run
```

The application runs migrations automatically before opening the HTTP listener, then runs the API and consumers in the same process. PostgreSQL 18 is required by the migration's `uuidv7()` default. Stop the local dependency stack with `docker compose -f docker-compose.dependencies.yaml down`; its named volumes remain intact.

## Environment variables

| Variable | Required | Example / default | Description |
| --- | --- | --- | --- |
| `DATABASE_URL` | Yes | `postgres://task_forge:change-me-db-password@localhost:6432/task_forge` | Application connection through PgBouncer |
| `DATABASE_MAX_CONNECTIONS` | No | `50` | Maximum application SQLx connections per replica, shared by API and workers; must be a positive integer |
| `MIGRATION_DATABASE_URL` | No | `postgres://task_forge:change-me-db-password@localhost:15432/task_forge` | Direct PostgreSQL connection for migrations |
| `HOST` | Yes | `0.0.0.0` | HTTP bind host |
| `PORT` | Yes | `8080` | HTTP port |
| `RUST_LOG` | No | `task_forge=debug` | Rust log filter |
| `RABBIT_MQ_URL` | Yes | `amqp://task_forge:change-me-rabbitmq-password@localhost:5673/task_forge` | RabbitMQ connection string |
| `RABBIT_MQ_EXCHANGE` | Yes | `task_forge` | RabbitMQ exchange name |
| `EMAIL_WORKER_CONSUMERS` | No | `2` | Email consumers per instance, from 1 to 255 |
| `EMAIL_WORKER_MAX_IN_FLIGHT` | No | `32` | Email prefetch/concurrency per consumer |
| `TASK_WORKER_CONSUMERS` | No | `2` | Task consumers per instance, from 1 to 255 |
| `TASK_WORKER_MAX_IN_FLIGHT` | No | `32` | Task prefetch/concurrency per consumer |

Required values have no built-in defaults. If omitted, `MIGRATION_DATABASE_URL` falls back to `DATABASE_URL`; `RUST_LOG` falls back to `debug`. Worker in-flight settings must be integers from 1 to 65,535. Keep `RABBIT_MQ_EXCHANGE=task_forge`: the email worker currently hardcodes that exchange for its follow-up messages.

Size `DATABASE_MAX_CONNECTIONS` across all replicas against PgBouncer and PostgreSQL capacity. Increasing it can increase database contention; it does not guarantee higher throughput.

PgBouncer uses transaction pooling. Keep `MIGRATION_DATABASE_URL` pointed directly at PostgreSQL because SQLx migrations use session-level advisory locks.

## API

| Method | Path | Behavior |
| --- | --- | --- |
| `GET` | `/health` | Returns plain text `ok` |
| `GET` | `/metrics` | Prometheus metrics |
| `POST` | `/task/create` | Inserts a task and publishes a worker message |
| `POST` | `/task/create-db` | Inserts a task without publishing |
| `GET` | `/task/:id` | Returns stored task metadata |
| `PUT` | `/task/update/:id` | Updates the stored task status |

### Health check

```http
GET /health
```

This is a process health response; it does not query PostgreSQL or RabbitMQ.

### Metrics

```http
GET /metrics
```

Returns `http_requests_total` (route, method, status class) and `http_request_duration_seconds` (route, method) in Prometheus format. Instrumentation currently covers create results, successful and failed GET detail lookups, and some update failures; it does not count every HTTP request. The Compose Prometheus configuration targets `host.docker.internal:8081`; change that target to `app:8080` to scrape the Compose application.

The Grafana dashboard includes request-rate and p95 latency panels for both task creation and `GET /task/:id`. Detail metrics use the route template `/task/:id`, method `GET`, and status classes `2xx`, `4xx`, or `5xx`; task IDs are not metric labels.

### Create a task

```http
POST /task/create
Content-Type: application/json
```

Request body:

```json
{
  "payload": {
    "source": "api"
  },
  "registry_name": "email_worker",
  "webhook_url": "https://example.com/webhook",
  "status": "Queue"
}
```

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `payload` | JSON value | Yes | Data processed by the worker |
| `registry_name` | String | Yes | Destination worker |
| `webhook_url` | Nonempty string | Yes | Stored callback URL; no webhook request is currently sent |
| `status` | String | Yes | One of `Queue`, `Success`, `Failed`, `Dlq`; normally `Queue` |

All fields must be non-null. `registry_name` and `webhook_url` are checked for nonempty strings; URL syntax is not validated. Status values are case-sensitive in JSON.

Successful response (HTTP 200):

```json
{
  "id": "019..."
}
```

Example:

```bash
curl -X POST http://localhost:8080/task/create \
  -H 'content-type: application/json' \
  -d '{
    "payload": {"source": "curl"},
    "registry_name": "email_worker",
    "webhook_url": "https://example.com/webhook",
    "status": "Queue"
  }'
```

### Create without dispatch

`POST /task/create-db` accepts the same body and returns HTTP 200 with `{"id":"..."}`. It bypasses worker-name routing validation and RabbitMQ publishing, while retaining repository batching. These rows are not picked up automatically by workers.

### Read a task

```bash
curl http://localhost:8080/task/REPLACE_WITH_TASK_ID
```

HTTP 200 returns these fields (timestamp and ID shown as examples):

```json
{
  "registry_name": "email_worker",
  "id": "01900000-0000-7000-8000-000000000000",
  "webhook_url": "https://example.com/webhook",
  "status": "Success",
  "created_at": "2026-12-06 00:00:00 UTC"
}
```

The response omits `payload`, `retry_count`, and `updated_at`. Status may still be `Queue` while processing runs.

### Update a task

```bash
curl -X PUT http://localhost:8080/task/update/REPLACE_WITH_TASK_ID \
  -H 'content-type: application/json' \
  -d '{"payload":{},"registry_name":"email_worker","webhook_url":"https://example.com/webhook","status":"Failed"}'
```

All four body fields are required, just as for create. The current repository persists only `status`: changing `payload`, `registry_name`, or `webhook_url` in this request has no stored effect. HTTP 200 returns `{"id":"..."}`. Updating a status does not publish or retry a job.

### Errors

Application errors use this envelope; `errors` is a field-error map for validation failures and `null` for other application errors:

```json
{
  "meta": {"success": false, "code": 404},
  "details": {
    "message": "Error validation",
    "exception": "INVALID_PAYLOAD",
    "errors": {"registry_name": ["required"]}
  }
}
```

| HTTP status | Exception | Trigger |
| --- | --- | --- |
| 400 | `INVALID_JSON` | JSON extraction fails, including invalid status enum values |
| 400 | `UNKNOWN_WORKER` | `/task/create` receives a worker name without a routing mapping |
| 404 | `INVALID_PAYLOAD` | Required fields are missing/null or required strings are empty |
| 404 | `TASK_NOT_FOUND` | Detail lookup fails, including database lookup errors |
| 500 | `INTERNAL_SERVER_ERROR` | Other database, publishing, or pipeline failures |

### Workers and delivery

| Registry | Routing key | Queue | Current handler |
| --- | --- | --- | --- |
| `email_worker` | `email_route` | `email_jobs` | Publishes a follow-up message to `task_forge`; does not send email |
| `task_forge` | `task_forge_route` | `task_forge_jobs` | Processes queued tasks and marks them `Success` or `Dlq` |

The public create route accepts `email_worker` and `export_worker`. `export_worker` maps to `export_route`, but has no consumer in this repository; use `email_worker` for the implemented flow. `task_forge` is an internal follow-up worker and is rejected by the public create route.

Each consumer has its own prefetch limit and processes up to `MAX_IN_FLIGHT` messages concurrently. With defaults, each worker type has two consumers with up to 32 jobs each. `TaskWorker` skips tasks whose status is no longer `Queue`. Its retry helper allows four total attempts with a one-second delay between failures and records retry counts before subsequent attempts. Exhaustion sets the database status to `Dlq`; no RabbitMQ dead-letter queue is configured.

Successful handlers acknowledge messages; handler errors reject and requeue them, and malformed message bodies are rejected without requeue. Database insertion and publishing are separate operations, so a failed HTTP response can leave a stored task. Retrying create can produce duplicates: there is no idempotency key. The publisher does not await broker confirmations, and messages are not marked persistent. HTTP success therefore does not guarantee worker completion or durable delivery.

To add a worker, implement `WorkerHandler` under `src/workers/`, export its module, register a `WorkerSpec` in `generate_worker` in `src/boostrap.rs`, and add its public routing mapping in `routing_key_for` in `src/application/usecases/task_usecase.rs` if clients should create jobs for it.

## Testing

Run Rust tests (the database batch integration test is ignored by default):

```bash
cargo test
```

Run the k6 configuration checks without a running server or k6 installation:

```bash
node --test tests/k6/options.test.mjs
```

The ignored Rust batch test requires a dedicated, empty PostgreSQL 18 database. It creates the `tasks` table and expects exactly 250 inserted rows:

```bash
TASK_BATCH_TEST_DATABASE_URL=postgres://USER:PASSWORD@localhost:15432/EMPTY_TEST_DATABASE \
  cargo test concurrent_inserts_return_their_own_ids -- --ignored
```

Run the Node.js HTTP integration test while the application is running:

```bash
npm run test:node
```

Use a different application URL with `BASE_URL`:

```bash
BASE_URL=http://localhost:8080 npm run test:node
```

Run the k6 load test:

```bash
k6 run k6/task-create.js
```

Set `BASE_URL` to target another instance:

```bash
BASE_URL=http://localhost:8080 k6 run k6/task-create.js
```

Supported modes:

| Mode | Endpoint | Description |
| --- | --- | --- |
| `create` | `POST /task/create` | PostgreSQL plus RabbitMQ publishing |
| `rabbit` | `POST /task/create` | Alias for PostgreSQL plus RabbitMQ |
| `batch-rabbit` | `POST /task/create` | Batched PostgreSQL writes plus one message per task |
| `create-db` | `POST /task/create-db` | PostgreSQL only |
| `postgres` | `POST /task/create-db` | Alias for PostgreSQL only |
| `detail` | `GET /task/:id` | Read task detail; requires `TASK_ID` |
| `health` | `GET /health` | Health endpoint only |

The application performs batching internally. k6 still sends individual HTTP requests; the application groups them in the `mpsc` writer pipeline. Monitor `dropped_iterations`, p95, p99, error rate, and completed worker jobs separately from accepted HTTP requests.

### Run for a fixed duration

Set `DURATION=1m` and `VUS=100` to run 100 concurrent virtual users for one minute:

```bash
export DURATION=1m
export VUS=100
k6 run k6/task-create.js
```

Keep `MODE=detail`, `TASK_ID`, and `BASE_URL` configured as above. This also works with `k6/health.js`. `DURATION` takes precedence over `ITERATIONS` and arrival-rate settings; throughput depends on response times. Requests already in flight can finish during a 30-second graceful stop. Unset `DURATION` to return to iteration or arrival-rate mode.

### Run a fixed number of iterations

Set `ITERATIONS` to run a total number of iterations shared across `VUS` concurrent virtual users. This takes precedence over arrival-rate settings (`TARGET_RPS`, `STEADY_LOAD`, `STAGE_DURATION`, `PREALLOCATED_VUS`, and `MAX_VUS`). `VUS` defaults to 1 and cannot exceed `ITERATIONS`; both must be positive integers. `MAX_DURATION` defaults to `10m` and limits how long the iteration scenario may run.

```bash
export BASE_URL=http://192.168.139.2:8080
export MODE=detail
export TASK_ID='REPLACE_WITH_EXISTING_TASK_ID'
export ITERATIONS=10000
export VUS=100
k6 run k6/task-create.js
```

The same `ITERATIONS`, `VUS`, and `MAX_DURATION` settings work with `k6/health.js`. Each iteration makes one request in detail or health mode; `MODE=both` makes two requests per iteration. Request failures still count as iterations. Unset `ITERATIONS` to return to arrival-rate testing.

### Dedicated batch-write script

[`k6/batch-write.js`](k6/batch-write.js) runs a constant arrival rate, defaulting to **500 requests/s for 60s**, with 100 preallocated VUs and a maximum of 500. It sends one task per request to `/task/create-db`; the repository batches concurrent requests into SQL inserts. It does not send an array of tasks or use client-side HTTP batching.

Start the API first, then run from the repository root:

```bash
BASE_URL=http://127.0.0.1:8080 k6 run k6/batch-write.js
```

Increase the write rate in separate runs:

```bash
TARGET_RPS=100 k6 run k6/batch-write.js
TARGET_RPS=250 k6 run k6/batch-write.js
TARGET_RPS=500 k6 run k6/batch-write.js
```

To include RabbitMQ publishing while retaining server-side database batching:

```bash
CREATE_PATH=/task/create TARGET_RPS=500 k6 run k6/batch-write.js
```

Supported environment variables are `BASE_URL`, `CREATE_PATH`, `TARGET_RPS`, `STAGE_DURATION`, `PREALLOCATED_VUS`, `MAX_VUS`, and `HTTP_TIMEOUT` (default `10s`). `MODE` and `STEADY_LOAD` from the older script do not affect this script. Use a reachable `BASE_URL`, such as the directly accessible Kubernetes Service URL, to change the traffic path. The same status, latency, error, and dropped-iteration thresholds apply as in `task-create.js`; this script also discards response bodies and checks HTTP 200 only.

Each successful request creates a database task. The default path does not dispatch workers; `/task/create` also publishes messages. Recorded benchmarks below identify which script was used for each run.

### Recorded k6 write benchmark: 500 requests/second

Two consecutive runs reported by the user on 2026-12-05 sustained approximately **500 database-only create requests/second for 60 seconds**, with **100% successful HTTP status checks, zero HTTP errors, and zero dropped iterations** in both runs. The commands and results below are transcribed from the supplied terminal output; these runs were not independently repeated.

| Test setting | Value |
| --- | --- |
| Script | `k6/task-create.js` |
| Target | `http://127.0.0.1:8080` |
| Mode / endpoint | `create-db` / `POST /task/create-db` |
| Write behavior | Repository batch insert; no RabbitMQ publishing or worker processing |
| HTTP request format | One task per request; batching happens inside the application |
| Executor | `ramping-arrival-rate`, one stage with start rate and target both 500 iterations/s |
| Stage duration | 60s per run |
| Preallocated / maximum VUs | 100 / 500 |
| Graceful stop | 30s; neither run had interrupted iterations |

#### Reproduce the test

Start the application and its dependencies first. For access to the Kubernetes Service through localhost, keep this command running in a separate terminal (skip it if port 8080 already serves the intended application):

```bash
kubectl -n task-forge port-forward svc/task-forge 8080:8080
```

From the repository root, verify connectivity and set the same parameters used in the reported runs:

```bash
export BASE_URL=http://127.0.0.1:8080
export MODE=create-db
export STEADY_LOAD=true
export STAGE_DURATION=60s
export PREALLOCATED_VUS=100
export MAX_VUS=500

curl -f "$BASE_URL/health"
```

A connectivity check at 1 request/s completed 10 iterations in 10 seconds before the load test. To repeat that check:

```bash
STAGE_DURATION=10s PREALLOCATED_VUS=1 MAX_VUS=1 TARGET_RPS=1 \
  k6 run k6/task-create.js
```

Run the 500 requests/s test twice, sequentially, waiting for each run to finish:

```bash
TARGET_RPS=500 k6 run k6/task-create.js
TARGET_RPS=500 k6 run k6/task-create.js
```

#### Reported results

| Metric | Run 1 | Run 2 |
| --- | --- | --- |
| Completed requests / iterations | 29,999 | 29,997 |
| Actual throughput | 499.838039 req/s | 499.798969 req/s |
| Successful status checks | 29,999 / 29,999 (100%) | 29,997 / 29,997 (100%) |
| HTTP failures | 0 (0%) | 0 (0%) |
| Dropped iterations | 0 | 0 |
| Interrupted iterations | 0 | 0 |
| HTTP latency, average | 12.03ms | 13.42ms |
| HTTP latency, minimum | 2.31ms | 2.58ms |
| HTTP latency, median | 11.51ms | 12.74ms |
| HTTP latency, p90 | 17.56ms | 19.67ms |
| HTTP latency, p95 | 19.04ms | 22.62ms |
| HTTP latency, p99 | 24.67ms | 39.84ms |
| HTTP latency, maximum | 174.65ms | 158.56ms |
| Iteration duration, average | 12.11ms | 13.53ms |
| Iteration duration, p95 / p99 | 19.14ms / 24.84ms | 22.77ms / 39.99ms |
| Maximum observed active VUs | 11 | 32 |
| Allocated VU capacity (`vus_max`) | 100 | 100 |
| Data received / sent | 4.6MB / 8.5MB | 4.6MB / 8.5MB |

Both runs passed all configured thresholds: checks above 99%, HTTP failures below 1%, p95 below 1,000ms, and no dropped iterations. The reported request counts are slightly below the nominal 30,000 requests; retain the measured counts rather than rounding them up.

These results demonstrate the tested **500 req/s database-only workload**, not maximum system throughput, GET performance, RabbitMQ throughput, worker completion rate, or an improvement over single-row writes. The current script checks HTTP 200 and discards response bodies; it does not independently verify inserted rows. Each successful database-only request creates a task without dispatching it to workers.

The current intended CPU budget is 0.5 CPU each for PostgreSQL, RabbitMQ, PgBouncer, and one Rust replica (2 CPUs combined), as detailed below. The supplied k6 output does not capture runtime resource settings or CPU/RAM usage during either run. The earlier resource snapshot is a separate measurement. The localhost target also does not establish the exact routing path from the summary alone; the reproduction above uses port-forward. For a separate test through the direct Kubernetes Service, change `BASE_URL` and record those results separately.

### Recorded k6 database + RabbitMQ benchmark: target 500 requests/second

A subsequent user-reported run on 2026-12-05 tested `MODE=create` (`POST /task/create`) at a target of **500 iterations/second for 60 seconds**. This path inserts tasks through the repository batch writer and publishes messages to RabbitMQ; registered workers process messages asynchronously.

**Overall result: failed the zero-dropped-iterations threshold.** All 29,920 completed requests returned HTTP 200, but k6 could not start 79 scheduled iterations. Those 79 iterations are load-generator scheduling misses, not 79 HTTP errors or evidence that RabbitMQ lost 79 messages. No iterations were interrupted.

#### Repeat the database + RabbitMQ workload

Use a reachable API URL. The following example retains the localhost target and VU settings from the preceding testing instructions; the supplied result does not include its command or complete environment, so these are reproduction parameters rather than independently confirmed settings for that run. If using Kubernetes through localhost, keep the port-forward command from the previous section running.

```bash
export BASE_URL=http://127.0.0.1:8080
export MODE=create
export STEADY_LOAD=true
export STAGE_DURATION=60s
export PREALLOCATED_VUS=100
export MAX_VUS=500

curl -f "$BASE_URL/health"
TARGET_RPS=500 k6 run k6/task-create.js
```

#### Reported results and comparison

| Metric | Database only, run 1 | Database only, run 2 | Database + RabbitMQ |
| --- | --- | --- | --- |
| Target throughput | 500 req/s | 500 req/s | 500 req/s |
| Actual throughput | 499.838039 req/s | 499.798969 req/s | 497.965001 req/s |
| Completed requests | 29,999 | 29,997 | 29,920 |
| Successful HTTP status checks | 100% | 100% | 100% |
| HTTP failure rate | 0% | 0% | 0% |
| Dropped iterations | 0 | 0 | 79 |
| HTTP latency, average | 12.03ms | 13.42ms | 80.6ms |
| HTTP latency, median | 11.51ms | 12.74ms | 73.37ms |
| HTTP latency, p95 | 19.04ms | 22.62ms | 160.61ms |
| HTTP latency, p99 | 24.67ms | 39.84ms | 242.22ms |
| All thresholds passed | Yes | Yes | **No** |

Additional database + RabbitMQ measurements:

| Metric | Value |
| --- | --- |
| HTTP latency, minimum / p90 / maximum | 13.67ms / 133.69ms / 374.16ms |
| Iteration duration, average / median | 80.72ms / 73.47ms |
| Iteration duration, p95 / p99 / maximum | 160.76ms / 242.4ms / 374.28ms |
| Active VUs reported, minimum / maximum | 9 / 99 |
| Allocated VU capacity (`vus_max`), minimum / maximum | 129 / 162 |
| Data received / sent | 4.6MB / 8.4MB |
| Completed / interrupted iterations | 29,920 / 0 |

| Threshold | Observed | Result |
| --- | --- | --- |
| `checks: rate>0.99` | 100% | Pass |
| `dropped_iterations: count==0` | 79 | **Fail** |
| `http_req_duration: p(95)<1000` | 160.61ms | Pass |
| `http_req_failed: rate<0.01` | 0% | Pass |

k6 ended with `thresholds on metrics 'dropped_iterations' have been crossed`. The green scenario completion indicator means the scenario finished; it does not override the failed threshold. This run therefore does not establish that the full scheduled 500 req/s load was delivered without drops.

The reported latency is higher than the database-only runs, but these outputs do not isolate the cause. VU allocation, load-generator CPU/RAM, request latency, application resources, database activity, and broker/worker load were not measured together. Increasing VUs alone is not proven to resolve the drops.

For follow-up runs, capture CPU/RAM alongside RabbitMQ Ready/Unacked counts, publish rates, acknowledgement rates, backlog after the test, and completed task statuses. HTTP 200 checks measure the API response after insert/publish; they do not independently verify broker delivery guarantees or worker completion. No RabbitMQ queue metrics or completion-time measurements were supplied for this run. The comparison above records the supplied outputs and was not independently rerun.

### Recorded 30-minute batch-write + RabbitMQ test

The user reported a **30-minute batch-write + RabbitMQ test** using `k6/batch-write.js`, targeting **500 requests/second** through `POST /task/create`. The supplied summary records **885,948 completed requests at 492.09187 req/s**, with all completed requests returning HTTP 200.

**Overall result: failed the zero-dropped-iterations threshold.** There were **14,053 dropped iterations**, despite zero HTTP failures. The latency and status-check thresholds passed. This result shows the observed throughput for this run; it does not establish sustained 500 req/s with no dropped load.

#### Repeat the 30-minute workload

Start the API and dependencies first. Use a reachable `BASE_URL`; if using localhost through Kubernetes, keep the port-forward from the earlier instructions running. This command reproduces the intended workload and makes the endpoint explicit. The exact original command, access path, and runtime resource settings were not included in the supplied summary.

```bash
k6 run \
  -e BASE_URL=http://127.0.0.1:8080 \
  -e CREATE_PATH=/task/create \
  -e TARGET_RPS=500 \
  -e STAGE_DURATION=30m \
  -e PREALLOCATED_VUS=100 \
  -e MAX_VUS=500 \
  k6/batch-write.js
```

The script uses `constant-arrival-rate`. Each HTTP request contains one task; concurrent requests are batched into database inserts by the server, followed by one RabbitMQ publication per task. The nominal scheduled workload is approximately 900,000 requests over 1,800 seconds. Actual counters below are preserved as reported rather than rounded to that target.

#### Reported measurements

| Metric | Result |
| --- | --- |
| Duration, reported by user | 30 minutes |
| Target rate | 500 req/s |
| Completed HTTP requests / iterations | 885,948 |
| Actual throughput | 492.09187 req/s |
| Successful HTTP status checks | 885,948 / 885,948 (100%) |
| HTTP failures | 0 / 885,948 (0%) |
| Dropped iterations | 14,053 (7.805613/s) |
| HTTP latency, average | 212.06ms |
| HTTP latency, minimum | 13.71ms |
| HTTP latency, median | 142.84ms |
| HTTP latency, p90 | 378.73ms |
| HTTP latency, p95 | 648.41ms |
| HTTP latency, p99 | 1.37s |
| HTTP latency, maximum | 3.52s |
| Iteration duration, average / minimum / median | 212.25ms / 13.77ms / 142.99ms |
| Iteration duration, p90 / p95 / p99 / maximum | 378.98ms / 648.77ms / 1.37s / 3.54s |
| Active VUs reported, final / minimum / maximum | 102 / 11 / 500 |
| Allocated VU capacity (`vus_max`), minimum / maximum | 100 / 500 |
| Data received | 136MB (75kB/s) |
| Data sent | 261MB (145kB/s) |

| Threshold | Observed | Result |
| --- | --- | --- |
| `checks: rate>0.99` | 100% | Pass |
| `dropped_iterations: count==0` | 14,053 | **Fail** |
| `http_req_duration: p(95)<1000` | 648.41ms | Pass |
| `http_req_failed: rate<0.01` | 0% | Pass |

Although p95 remained below one second, p99 reached 1.37s and the slowest HTTP request took 3.52s. There is no configured p99 threshold, so this tail latency does not itself fail the current thresholds.

Active VUs reached the configured maximum of 500. The drops mean scheduled iterations could not start when required; they are not HTTP failures or a count of lost RabbitMQ messages. The summary alone cannot determine whether application latency, generator resources, VU initialization, database contention, broker activity, or another limit caused the drops. It also does not show when during the 30 minutes the drops or latency spikes occurred.

The intended resource configuration is documented below, but no concurrent CPU/RAM measurements, queue depth, acknowledgement rates, or completed-task counts were supplied for this run. HTTP 200 after insert/publish does not measure asynchronous worker completion or independently verify persisted rows and message delivery. The result was documented from the user's output without rerunning the test. Repeating the test creates additional database tasks and RabbitMQ traffic.

### Recorded 10-minute create test: 1,000 concurrent VUs

The user supplied the following k6 result on 2026-12-06. The test completed **958,562 requests at 1,596.26 requests/second**, with **100% HTTP 200 checks and zero HTTP failures**, but **failed the p95 latency threshold**. This is a reported run; it was not independently repeated.

#### CPU budget

The documented main-stack budget is **2 CPUs in aggregate**, allocated as follows:

| Component | Runtime | CPU limit |
| --- | --- | --- |
| Rust API and workers, one replica | Kubernetes | 0.5 CPU |
| PostgreSQL | Docker | 0.5 CPU |
| PgBouncer | Docker | 0.5 CPU |
| RabbitMQ | Docker | 0.5 CPU |
| **Main stack total** | | **2 CPUs** |

These are configured CPU limits, not measured CPU consumption during the test. Monitoring, Kubernetes system services, and additional workloads are outside this budget. OrbStack exposes 4 CPUs to the shared environment; this benchmark is documented against the main stack's 2-CPU budget, not an isolated 2-CPU machine. The k6 output alone does not verify the limits active during the run.

#### Workload and reproduction

The original command was:

```bash
k6 run k6/task-create.js
```

The output identifies the `fixed_duration` scenario with **1,000 constant VUs for 10 minutes** and a **30-second graceful stop**. With the current script, this corresponds to `DURATION=10m` and `VUS=1000` supplied through the environment. The check label confirms a create workload, but the summary does not show `BASE_URL`, `MODE`, or `CREATE_PATH`. The script defaults to `MODE=create` and `POST /task/create`, which inserts into PostgreSQL and publishes to RabbitMQ; an exported `CREATE_PATH` or database-only mode could change that path.

To repeat the intended database + RabbitMQ workload explicitly, with the service running:

```bash
k6 run \
  -e BASE_URL=http://127.0.0.1:8080 \
  -e MODE=create \
  -e CREATE_PATH=/task/create \
  -e DURATION=10m \
  -e VUS=1000 \
  k6/task-create.js
```

Use the reachable application URL for your deployment. For Kubernetes access through localhost, keep `kubectl -n task-forge port-forward svc/task-forge 8080:8080` running in another terminal. This command makes the intended workload explicit; it does not establish the original run's exact target or network path.

#### Reported results

| Measurement | Reported value |
| --- | --- |
| Executor | `constant-vus` (`fixed_duration`) |
| Concurrent virtual users | 1,000 throughout the run |
| Configured duration | 10m, plus up to 30s graceful stop |
| Reported elapsed time | 10m00.5s |
| Completed requests / iterations | 958,562 / 958,562 |
| Average request throughput | 1,596.259559 requests/s |
| Successful checks | 958,562 / 958,562 (100%) |
| HTTP failures | 0 / 958,562 (0%) |
| Dropped / interrupted iterations | 0 / 0 |
| Response time: average | 625.92ms |
| Response time: minimum / median | 12.94ms / 579.65ms |
| Response time: p90 / p95 / p99 | 984.01ms / 1.18s / 1.77s |
| Response time: maximum | 5.86s |
| Iteration duration: average | 626.13ms |
| Iteration duration: minimum / median | 12.99ms / 579.75ms |
| Iteration duration: p90 / p95 / p99 | 984.39ms / 1.18s / 1.77s |
| Iteration duration: maximum | 5.86s |
| Data received | 147 MB (244 kB/s) |
| Data sent | 274 MB (456 kB/s) |

| Threshold | Result | Observed value |
| --- | --- | --- |
| `checks: rate>0.99` | Passed | 100% |
| `dropped_iterations: count==0` | Passed | 0 |
| `http_req_failed: rate<0.01` | Passed | 0% |
| `http_req_duration: p(95)<1000` | **Failed** | **1.18s**, approximately 180ms above the 1s limit |

k6 ended with `thresholds on metrics 'http_req_duration' have been crossed` because the latency requirement was missed, despite every HTTP request succeeding. Expected-response latency statistics matched the overall HTTP statistics.

#### Interpretation and limits

This is a closed-loop concurrency test: each VU starts its next iteration after the previous one completes. The script has no deliberate sleep between create requests. Throughput is an observed result rather than a configured arrival rate. As a consistency check, 1,000 VUs divided by the average 0.62613-second iteration duration gives roughly 1,597 iterations/s, close to the reported throughput. Zero dropped iterations in this executor does not demonstrate capacity for a higher fixed arrival rate.

The run demonstrates successful HTTP create responses under the observed workload, with a p95 latency above the configured target. It does not establish maximum sustainable throughput, identify a bottleneck, or prove that all tasks completed asynchronously. The supplied output contains no simultaneous CPU/RAM readings, resource limits, replica count, RabbitMQ queue depth, final task statuses, or end-to-end worker latency. Resource snapshots elsewhere in this README are separate observations and should not be treated as measurements from this run.

For the next comparison, capture Grafana CPU/memory and HTTP latency over the same test window, plus queue backlog and completed task counts. Keep the executor, endpoint, deployment resources, and network path consistent before comparing results with earlier arrival-rate tests.

## Current resource configuration

**Main application stack: 2 CPUs total** (0.5 CPU each for the Rust application, PostgreSQL, PgBouncer, and RabbitMQ). This budget excludes monitoring, system services, and duplicate database workloads.

The local setup uses the OrbStack Docker and Kubernetes contexts. The live snapshot below records observed usage; the following specification tables describe the deployment files. Usage changes with traffic, and settings applied directly to running containers or the cluster may differ from the files.

### Historical environment snapshot (shared host capacity)

Measured on **2026-12-05 at approximately 11:39 UTC / 18:39 WIB**, without starting a load test, before the CPU limit changes documented below. These samples retain the limits observed at collection time; they describe neither current limits nor peak usage or benchmark capacity.

| Environment specification | Observed value |
| --- | --- |
| Docker architecture | `aarch64` (ARM64) |
| CPUs visible to Docker / Kubernetes node | 4 CPUs |
| Docker environment memory | 4,180,480,000 bytes, approximately 3.89GiB |
| Kubernetes node | `orbstack`, Ready |
| Kubernetes allocatable CPU / memory | 4 CPUs / 4,082,500Ki, approximately 3.89GiB |
| Kubernetes reported ephemeral storage capacity | 20,736Mi, approximately 20.25GiB; capacity, not free space |
| Node MemoryPressure / DiskPressure / PIDPressure | All `False` at collection time |
| Application replicas | 1 ready; HPA range 1–2 |

Docker and Kubernetes workloads share the OrbStack environment; their reported CPU and RAM capacities must not be added together as separate machines. These are environment-visible resources, not the physical Mac's full hardware specifications.

**Docker Compose dependency containers** (`docker stats` and `docker inspect`):

| Container | CPU usage | CPU cap | RAM usage | Container RAM cap | Network received / sent | Block read / written | PIDs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `task-forge-postgres` | 0.00% | 1 CPU | 20.2MiB | Not configured | 6.13MB / 2.68MB | 605MB / 84.4MB | 10 |
| `task-forge-pgbouncer` | 0.03% | 0.5 CPU | 1.258MiB | Not configured | 9.33MB / 8.54MB | 284MB / 2.57MB | 1 |
| `task-forge-rabbitmq` | 0.27% | 1 CPU | 44.71MiB | Not configured | 21kB / 17.3kB | 846MB / 71.2MB | 32 |

Docker CPU percentages use approximately 100% per fully used CPU. Network and block I/O are cumulative counters, not per-second rates; PIDs include processes/threads reported by Docker. All three containers have `HostConfig.Memory=0`: the approximately 3.89GiB shown as their limit in `docker stats` is the shared environment ceiling, not a dedicated memory allocation per container.

**Kubernetes workloads** (`kubectl top pods` and live controller resource specifications):

| Workload | Ready / desired replicas | CPU usage | RAM usage | CPU request / limit per container | RAM request / limit per container |
| --- | --- | --- | --- | --- | --- |
| Task Forge | 1 / 1 | 1m | 20Mi | 500m / 2 CPUs | 192Mi / 1Gi |
| PostgreSQL StatefulSet | 1 / 1 | 5m | 24Mi | 500m / 1,500m | 512Mi / 1Gi |
| PgBouncer | 1 / 1 | 4m | 12Mi | 50m / 500m | 32Mi / 128Mi |
| Prometheus | 1 / 1 | 2m | 39Mi | 100m / 500m | 256Mi / 768Mi |
| Grafana | 0 / 1 | Unavailable | Unavailable | 50m / 300m | 128Mi / 384Mi |

`1m` is 0.001 CPU. Requests and limits are specifications, not measured usage. The running namespace contains PostgreSQL and PgBouncer Pods in addition to the Docker dependency containers; both sets consume resources. This inventory does not establish which database the application is connected to.

The observed Kubernetes persistent volume claims are:

| PVC | Status | Capacity requested/reported | Access mode | Storage class |
| --- | --- | --- | --- | --- |
| `postgres-data-task-forge-postgres-0` | Bound | 10Gi | ReadWriteOnce | `local-path` |
| `rabbitmq-data-task-forge-rabbitmq-0` | Bound | 10Gi | ReadWriteOnce | `local-path` |

PVC capacity does not show actual disk consumption or guarantee a filesystem quota with local-path storage. No RabbitMQ StatefulSet was present in the controller inventory; its PVC still exists.

At collection time the namespace also contained **757 Pods with reason `Evicted`**, two with reason `OutOfcpu`, and one Pending Pod. These historical Pod records are not 757 running workloads. Grafana had no ready replica. Their causes were not investigated as part of this specification snapshot.

### Full Docker Compose stack specification

[`docker-compose.yml`](docker-compose.yml) is the alternative full stack, including the API. PostgreSQL, PgBouncer, and RabbitMQ each have a **0.5-CPU limit** (1.5 CPUs combined); the Rust application has a **0.5-CPU limit**, for a combined ceiling of **2 CPUs**. Prometheus has no configured CPU cap. No memory caps, CPU reservations, or memory reservations are declared. All services share the available environment resources.

| Service | Image / build | Host port → container port | Configured persistent storage |
| --- | --- | --- | --- |
| `postgres` | `postgres:18-alpine` | `5432 → 5432` | `task_forge_postgres` volume at `/var/lib/postgresql` |
| `pgbouncer` | `edoburu/pgbouncer:v1.26.0-p0` | `127.0.0.1:6432 → 5432` | No volume configured |
| `rabbitmq` | `rabbitmq:3-management-alpine` | `5673 → 5672`, `15673 → 15672` | No volume configured |
| `app` | Local `Dockerfile`, build context `.` | `8080 → 8080` | No volume configured |
| `prometheus` | `prom/prometheus:v2.53.0` | `9090 → 9090` | Read-only config bind mount; no metrics data volume configured |

This stack uses PgBouncer transaction pooling with default pool size 50, maximum 50 database connections, maximum 200 client connections, and tracking for 100 prepared statements. PostgreSQL, PgBouncer, and RabbitMQ health checks run every 5s with 5s timeouts and 10 retries. The application waits for all three to become healthy.

### Docker Compose dependency stack specification

[`docker-compose.dependencies.yaml`](docker-compose.dependencies.yaml) runs these three containers alongside the Kubernetes application:

| Container | Image | CPU cap | RAM cap / reservation | Host port → container port | Persistent mount |
| --- | --- | --- | --- | --- | --- |
| `task-forge-postgres` | `postgres:18-alpine` | 0.5 CPU | Not configured | `15432 → 5432` | Named volume at `/var/lib/postgresql` |
| `task-forge-pgbouncer` | `edoburu/pgbouncer:v1.26.0-p0` | 0.5 CPU | Not configured | `6432 → 5432` | None configured |
| `task-forge-rabbitmq` | `rabbitmq:3-management-alpine` | 0.5 CPU | Not configured | `5673 → 5672`, `15673 → 15672` | Named volume at `/var/lib/rabbitmq` |

No CPU reservation or storage size cap is configured. PostgreSQL and PgBouncer health checks use a 5s interval, 3s timeout, and 12 retries; RabbitMQ uses a 10s interval, 5s timeout, and 12 retries. PgBouncer waits for PostgreSQL to become healthy.

### Application in Kubernetes, dependencies in Docker

[`k8s/kustomization.yaml`](k8s/kustomization.yaml) includes the namespace, Secrets, application Deployment, LoadBalancer Service, and HPA. PostgreSQL, PgBouncer, and RabbitMQ run through [`docker-compose.dependencies.yaml`](docker-compose.dependencies.yaml).

| Component | Runtime | CPU request | CPU limit | Memory request | Memory limit |
| --- | --- | --- | --- | --- | --- |
| Task Forge, per application container | Kubernetes | 500m (0.5 CPU) | 0.5 CPU | 192Mi | 1Gi |
| Dependency wait init container, during startup only | Kubernetes | 10m | 50m | 8Mi | 32Mi |
| PostgreSQL | Docker | Not configured | 0.5 CPU | Not configured | Not configured |
| PgBouncer | Docker | Not configured | 0.5 CPU | Not configured | Not configured |
| RabbitMQ | Docker | Not configured | 0.5 CPU | Not configured | Not configured |

Kubernetes requests guide scheduling; CPU limits cap CPU usage and memory limits can cause an out-of-memory termination. Docker dependencies have CPU caps but no configured memory caps, so their memory use shares the available OrbStack environment memory.

The Deployment starts with one replica. The HPA is fixed at **1 replica** (`minReplicas: 1`, `maxReplicas: 1`) to keep the combined application and Docker dependency CPU ceiling at 2 CPUs. Its configured CPU target remains **80% of requested CPU** (400m average usage per application container with the current 500m request). CPU autoscaling requires working resource metrics.

The application Pod has no persistent volume, ephemeral-storage request/limit, or PID limit declared in its manifest. It uses a 30s termination grace period and RollingUpdate with `maxUnavailable: 1`, `maxSurge: 0`. The init container checks dependency ports every 2s, then waits another 10s. Startup, readiness, and liveness probes use `/health`:

| Probe | Interval | Timeout | Consecutive failure threshold |
| --- | --- | --- | --- |
| Startup | 2s | 3s | 30 |
| Readiness | 5s | 3s | 6 |
| Liveness | 10s | 5s | 6 |

| Application replicas | Application CPU requests | Application CPU limits | Application memory requests | Application memory limits | CPU limits including Docker dependencies |
| --- | --- | --- | --- | --- | --- |
| 1 | 0.5 CPU | 0.5 CPU | 192Mi | 1Gi | 2 CPUs |

These totals cover one Rust replica plus the three Docker dependencies. They exclude the additional PostgreSQL/PgBouncer Kubernetes workloads observed in the earlier snapshot, Kubernetes system services, monitoring, k6, and the host. CPU limits are ceilings, not reserved physical cores or a guarantee that the host has that capacity. There is no bounded total memory limit for this setup because the Docker dependencies have no memory caps.

The last measured OrbStack environment exposes 4 CPUs. The selected application stack is capped at 2 CPUs in aggregate; this does not cap the entire OrbStack environment at 2 CPUs or reserve physical cores. Kubernetes CPU requests and all memory settings remain unchanged. The separate PostgreSQL and PgBouncer Kubernetes manifests also specify 500m CPU limits per container; running them alongside the Docker dependencies adds to the total.

### Database, queues, and worker settings

| Setting | Configured value |
| --- | --- |
| Application image | `task-forge:detail-metrics-v1`, pull policy `Never` |
| Application Service | LoadBalancer, port `8080` |
| PostgreSQL image | `postgres:18-alpine` |
| PostgreSQL storage | Docker volume `task-forge-postgres-data`, no configured size cap |
| RabbitMQ image | `rabbitmq:3-management-alpine` |
| RabbitMQ storage | Docker volume `task-forge-rabbitmq-data`, no configured size cap |
| SQLx connection pool | Maximum 50 application connections per replica by default (`DATABASE_MAX_CONNECTIONS`); migrations use a separate single-connection pool |
| PgBouncer pool mode | `transaction` |
| PgBouncer default pool size | 50 server connections per user/database pool |
| PgBouncer maximum database connections | 100 server connections per database |
| PgBouncer maximum client connections | 1,000 |
| PgBouncer tracked prepared statements | 100 |
| Create pipeline queue | 10,000 commands per replica |
| Repository insert queue | 10,000 commands per replica |
| Batch collection, at each layer | Up to 1,000 commands or 10ms collection window |
| Email consumers | 2 per replica, maximum 32 in-flight jobs per consumer |
| Task consumers | 2 per replica, maximum 32 in-flight jobs per consumer |

Each worker type can have up to 64 jobs in flight with the configured single application replica. The API and both worker types share the application container's resources. Database-only creates bypass the publishing pipeline but still use the repository batch writer; a single-INSERT baseline is not currently available.

Dependency host ports are `15432` for direct PostgreSQL migration connections, `6432` for PgBouncer, `5673` for RabbitMQ AMQP, and `15673` for RabbitMQ management. Application pods connect through `host.docker.internal`.

### Optional monitoring and other deployment files

[`k8s/monitoring.yaml`](k8s/monitoring.yaml) is applied separately and is not included by `kubectl apply -k k8s/`.

| Optional component | CPU request | CPU limit | Memory request | Memory limit |
| --- | --- | --- | --- | --- |
| Prometheus | 100m | 500m | 256Mi | 768Mi |
| Grafana | 50m | 300m | 128Mi | 384Mi |

Together these add 150m CPU and 384Mi memory in requests, with limits of 800m CPU and 1,152Mi memory. Prometheus uses `emptyDir` storage, which does not survive Pod replacement.

The PostgreSQL and PgBouncer manifests in `k8s/postgres.yaml` and `k8s/pgbouncer.yaml` are also excluded from the current kustomization. Their resource settings do not apply to the Docker dependencies above. Exclusion from Kustomize does not remove previously deployed resources: the live snapshot shows both workloads and monitoring already deployed.

### Check live settings and usage before a benchmark

```bash
kubectl -n task-forge get deployment task-forge -o yaml
kubectl -n task-forge get pods --field-selector=status.phase=Running
kubectl -n task-forge get hpa,pvc
kubectl describe node orbstack
kubectl top pods -n task-forge
docker stats --no-stream task-forge-postgres task-forge-pgbouncer task-forge-rabbitmq
docker inspect task-forge-postgres task-forge-pgbouncer task-forge-rabbitmq \
  --format '{{.Name}} NanoCPUs={{.HostConfig.NanoCpus}} MemoryBytes={{.HostConfig.Memory}}'
```

`kubectl top` requires resource metrics. For Docker inspection, `NanoCPUs=1000000000` means a 1-CPU cap and `MemoryBytes=0` means no configured container memory limit. Record actual replica count, resource usage, and whether k6 runs on the same host alongside each benchmark result.

## Historical benchmark result

In a Kubernetes load test, the system handled approximately **2,000 HTTP requests per second** with the following resource limits:

| Component | Resources |
| --- | --- |
| PostgreSQL | 1 vCPU, 1 GB RAM |
| RabbitMQ | 1 vCPU, 500 MB RAM |
| Application pod | 0.5 vCPU, 256 MB RAM |

This previously documented result describes HTTP request throughput and uses different resource limits from the current configuration above. It has not been rerun or verified for the current setup. A complete benchmark report should also include test duration, replica count, p95/p99 latency, error rate, dropped iterations, and the number of tasks actually completed by workers.

## Kubernetes deployment

Kubernetes manifests are available in [`k8s/`](k8s/). Local k3s image import and port-forward instructions are available in [`k8s/README.md`](k8s/README.md).

```bash
docker compose -f docker-compose.dependencies.yaml up -d
docker build -t task-forge:detail-metrics-v1 .
# Make the image available to your Kubernetes node before applying.
kubectl apply -k k8s/
kubectl -n task-forge rollout status deployment/task-forge
kubectl -n task-forge get pods,svc
```

Replace placeholder secrets in `k8s/namespace-secrets.yaml` and the Grafana password in `k8s/monitoring.yaml` before deployment.

## Project structure

```text
.
├── migrations/       # PostgreSQL migrations
├── monitoring/       # Prometheus configuration and dashboards
├── k8s/               # Kubernetes manifests and Kustomize files
├── k6/                # Load-test scenarios
├── tests/node/        # HTTP integration tests
├── src/
│   ├── config/        # Application and database configuration
│   ├── core/          # Worker, consumer, and publisher abstractions
│   ├── infra/         # RabbitMQ and persistence integrations
│   ├── presentation/  # HTTP routes
│   ├── application/   # Use cases and batching pipeline
│   ├── workers/       # Worker implementations
│   └── utils/         # Error handling and helpers
├── Dockerfile
├── docker-compose.yml
└── Cargo.toml
```

## Task states

- `Queue`: waiting to be processed.
- `Success`: processing completed successfully.
- `Failed`: processing failed.
- `Dlq`: processing failed after the retry limit.

JSON uses these enum names; PostgreSQL stores `QUEUE`, `SUCCESS`, `FAILED`, and `DLQ`. The included worker sets `Success` or `Dlq`; it does not automatically set `Failed`.

## Contributing

1. Create a branch from the main branch.
2. Implement the change with relevant tests.
3. Run `cargo fmt`, `cargo clippy`, and `cargo test`.
4. Open a pull request with the change description and verification steps.

## License

No license has been selected yet. Add a `LICENSE` file before publishing or distributing the project.
