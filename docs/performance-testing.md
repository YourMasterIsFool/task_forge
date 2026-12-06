# Performance testing

This report records user-supplied k6 results for Task Forge. Commands run from the repository root. Results describe the supplied runs; they were not independently repeated when this report was written. Architecture, setup, API behavior, and current configuration are documented in the [project README](../README.md).

The main stack's configured CPU budget is **2 CPUs total**: 0.5 CPU each for one Rust application replica, PostgreSQL, PgBouncer, and RabbitMQ. The shared OrbStack environment exposes 4 CPUs. Monitoring, Kubernetes system services, and additional workloads are outside the main-stack budget. No simultaneous resource measurements were supplied for the new detail run.

## Latest 10-minute runs

| Measurement | Create | Detail |
| --- | --- | --- |
| Concurrent VUs | 1,000 | 100 |
| Completed requests | 958,562 | 809,830 |
| Throughput | 1,596.26 req/s | 1,349.67 req/s |
| Average HTTP latency | 625.92ms | 73.99ms |
| p95 / p99 HTTP latency | 1.18s / 1.77s | 146.31ms / 314.17ms |
| HTTP failures | 0 | 0 |
| p95 < 1s threshold | Failed | Passed |

These runs use different concurrency levels and exercise different operations. They do not establish comparative maximum capacity or an optimization speedup. Detail repeatedly reads one task; create stores new tasks and, on the default create path, publishes work for asynchronous processing.

## Detail benchmark: 100 VUs for 10 minutes

The supplied output reports **809,830 GET requests**, averaging **1,349.67051 requests/s**, with **100% successful HTTP 200 checks** and **all configured thresholds passed**.

### Original command

```bash
k6 run \
  -e BASE_URL=http://192.168.139.2:8080 \
  -e MODE=detail \
  -e TASK_ID=01a212e2-bec2-7036-90d2-e66f491d4f2e \
  -e ITERATION=2000 -e DURATION=10m \
  -e VUS=100 \
  k6/task-create.js
```

`ITERATION` (singular) is not read by this script. The supported variable is `ITERATIONS`, but `DURATION` takes precedence over it. This run therefore used `constant-vus` with 100 VUs for 10 minutes, not a fixed total of 2,000 iterations. Each iteration issues one `GET /task/:id` to the same task ID, with no deliberate sleep.

### Reproduce

Use a reachable Service address and an existing task ID:

```bash
k6 run \
  -e BASE_URL=http://192.168.139.2:8080 \
  -e MODE=detail \
  -e TASK_ID=REPLACE_WITH_EXISTING_TASK_ID \
  -e DURATION=10m \
  -e VUS=100 \
  k6/task-create.js
```

For a fixed total of 2,000 iterations, omit `DURATION` and use `-e ITERATIONS=2000 -e VUS=100` instead. Ensure `DURATION` is also unset in the shell environment.

### Reported measurements

| Measurement | Value |
| --- | --- |
| Script | `k6/task-create.js` |
| Mode / endpoint | `detail` / `GET /task/:id` |
| Target | `http://192.168.139.2:8080` |
| Executor / scenario | `constant-vus` / `fixed_duration` |
| Active / maximum VUs | 100 / 100 |
| Duration | 10m, plus up to 30s graceful stop |
| Reported elapsed time | 10m00.0s |
| Completed requests / iterations | 809,830 / 809,830 |
| Request / iteration throughput | 1,349.67051 per second |
| Successful checks | 809,830 / 809,830 (100%) |
| Failed checks / HTTP failures | 0 / 0 |
| Dropped / interrupted iterations | 0 / 0 |
| HTTP latency: average / median | 73.99ms / 70.98ms |
| HTTP latency: minimum / maximum | 10.32ms / 2.37s |
| HTTP latency: p90 / p95 / p99 | 105.21ms / 146.31ms / 314.17ms |
| Iteration duration: average / median | 74.08ms / 71.05ms |
| Iteration duration: minimum / maximum | 10.36ms / 2.37s |
| Iteration duration: p90 / p95 / p99 | 105.31ms / 146.46ms / 314.63ms |
| Data received | 241 MB (401 kB/s) |
| Data sent | 93 MB (155 kB/s) |

Expected-response latency statistics matched the overall HTTP statistics.

| Threshold | Result | Observed value |
| --- | --- | --- |
| `checks: rate>0.99` | Passed | 100% |
| `dropped_iterations: count==0` | Passed | 0 |
| `http_req_duration: p(95)<1000` | Passed | 146.31ms |
| `http_req_failed: rate<0.01` | Passed | 0% |

### Interpretation and limits

The detail endpoint met the configured p95 target under the reported workload. The 2.37-second maximum shows that some requests were slower than one second even though the p95 threshold passed.

This is a closed-loop test: throughput depends on response time because each VU waits for its current iteration to finish. Zero dropped iterations does not prove the service can sustain a separately specified arrival rate. Repeated access to one task can benefit from PostgreSQL buffer and operating-system caches; the run does not represent random reads across a large task dataset or a cold-cache test. The check verifies HTTP 200, not the returned task fields.

The summary does not include simultaneous CPU/RAM usage, database wait statistics, network saturation, other active workloads, or the exact deployed revision. No bottleneck or maximum throughput is established by this result. Earlier connection-timeout observations were separate from this successful run and are not included in its failure count.

## Recorded create benchmarks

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

The current intended CPU budget is 0.5 CPU each for PostgreSQL, RabbitMQ, PgBouncer, and one Rust replica (2 CPUs combined), as detailed in the project README. The supplied k6 output does not capture runtime resource settings or CPU/RAM usage during either run. The historical resource snapshot is a separate measurement. The localhost target also does not establish the exact routing path from the summary alone; the reproduction above uses port-forward. For a separate test through the direct Kubernetes Service, change `BASE_URL` and record those results separately.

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

The intended resource configuration is documented in the project README, but no concurrent CPU/RAM measurements, queue depth, acknowledgement rates, or completed-task counts were supplied for this run. HTTP 200 after insert/publish does not measure asynchronous worker completion or independently verify persisted rows and message delivery. The result was documented from the user's output without rerunning the test. Repeating the test creates additional database tasks and RabbitMQ traffic.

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

The run demonstrates successful HTTP create responses under the observed workload, with a p95 latency above the configured target. It does not establish maximum sustainable throughput, identify a bottleneck, or prove that all tasks completed asynchronously. The supplied output contains no simultaneous CPU/RAM readings, resource limits, replica count, RabbitMQ queue depth, final task statuses, or end-to-end worker latency. Resource snapshots elsewhere in this report are separate observations and should not be treated as measurements from this run.

For the next comparison, capture Grafana CPU/memory and HTTP latency over the same test window, plus queue backlog and completed task counts. Keep the executor, endpoint, deployment resources, and network path consistent before comparing results with earlier arrival-rate tests.

## Historical resource observations

### Historical environment snapshot (shared host capacity)

Measured on **2026-12-05 at approximately 11:39 UTC / 18:39 WIB**, without starting a load test, before the CPU limit changes documented in the project README. These samples retain the limits observed at collection time; they describe neither current limits nor peak usage or benchmark capacity.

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

## Historical benchmark result

In a Kubernetes load test, the system handled approximately **2,000 HTTP requests per second** with the following resource limits:

| Component | Resources |
| --- | --- |
| PostgreSQL | 1 vCPU, 1 GB RAM |
| RabbitMQ | 1 vCPU, 500 MB RAM |
| Application pod | 0.5 vCPU, 256 MB RAM |

This previously documented result describes HTTP request throughput and uses different resource limits from the current configuration in the project README. It has not been rerun or verified for the current setup. A complete benchmark report should also include test duration, replica count, p95/p99 latency, error rate, dropped iterations, and the number of tasks actually completed by workers.
