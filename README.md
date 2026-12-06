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

Each successful request creates a database task. The default path does not dispatch workers; `/task/create` also publishes messages. The [performance report](docs/performance-testing.md) identifies which script was used for each recorded run.

### Performance reports

Recorded create and detail benchmarks, threshold results, reproduction commands, and historical resource observations are documented in [Performance testing](docs/performance-testing.md).

## Current resource configuration

**Main application stack: 2 CPUs total** (0.5 CPU each for the Rust application, PostgreSQL, PgBouncer, and RabbitMQ). This budget excludes monitoring, system services, and duplicate database workloads.

The local setup uses the OrbStack Docker and Kubernetes contexts. The following tables describe the deployment files. Historical usage snapshots are retained in the [performance report](docs/performance-testing.md#historical-environment-snapshot-shared-host-capacity). Usage changes with traffic, and settings applied directly to running containers or the cluster may differ from the files.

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

These totals cover one Rust replica plus the three Docker dependencies. They exclude the additional PostgreSQL/PgBouncer Kubernetes workloads recorded in the performance report’s historical snapshot, Kubernetes system services, monitoring, k6, and the host. CPU limits are ceilings, not reserved physical cores or a guarantee that the host has that capacity. There is no bounded total memory limit for this setup because the Docker dependencies have no memory caps.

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

The PostgreSQL and PgBouncer manifests in `k8s/postgres.yaml` and `k8s/pgbouncer.yaml` are also excluded from the current kustomization. Their resource settings do not apply to the Docker dependencies above. Exclusion from Kustomize does not remove previously deployed resources: the historical snapshot in the performance report recorded both workloads and monitoring already deployed.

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
├── docs/             # Performance reports and benchmark results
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
