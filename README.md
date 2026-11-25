# Task Forge

Task Forge adalah layanan task processing berbasis Rust yang menerima task melalui HTTP API, menyimpannya ke PostgreSQL, lalu meneruskannya ke worker melalui RabbitMQ. Project ini juga menyediakan endpoint health check dan Prometheus metrics, serta konfigurasi deployment menggunakan Docker Compose dan Kubernetes.

## Fitur

- HTTP API menggunakan Axum.
- Penyimpanan task di PostgreSQL dengan migrasi otomatis saat aplikasi dijalankan.
- Asynchronous job processing menggunakan RabbitMQ.
- Worker `email_worker` dan `task_forge` dengan retry hingga 3 kali.
- Health check pada endpoint `/health`.
- Metrics Prometheus pada endpoint `/metrics`.
- Local development menggunakan Docker Compose.
- Deployment Kubernetes menggunakan Kustomize.
- Integration test Node.js dan load test k6.

## Arsitektur

```text
Client
  │
  ▼
Axum API ───────► PgBouncer ─────► PostgreSQL
  │
  └─────────────► RabbitMQ ─────► Workers
                                  ├── email_worker
                                  └── task_forge

Prometheus ─────► /metrics
```

Saat task dibuat, API menyimpan data ke PostgreSQL dan mem-publish pesan ke exchange RabbitMQ. Worker memproses pesan secara asynchronous dan memperbarui status task.

## Teknologi

- Rust 2024 edition
- Tokio dan Axum
- PostgreSQL
- RabbitMQ
- SQLx
- Prometheus
- Docker / Docker Compose
- Kubernetes / Kustomize

## Persyaratan

Untuk menjalankan project secara lokal, siapkan:

- Rust stable dan Cargo
- Docker dan Docker Compose
- Node.js 18 atau lebih baru untuk integration test
- k6, hanya jika ingin menjalankan load test

## Menjalankan dengan Docker Compose

Cara paling mudah untuk menjalankan seluruh service:

```bash
docker compose up --build
```

Service yang tersedia:

| Service | URL / Port | Keterangan |
| --- | --- | --- |
| Task Forge | `http://localhost:8080` | HTTP API |
| PostgreSQL | `localhost:5432` | Database task |
| PgBouncer | `localhost:6432` | Connection pool PostgreSQL |
| RabbitMQ AMQP | `localhost:5673` | Message broker |
| RabbitMQ Management | `http://localhost:15673` | User/password: `task_forge` |
| Prometheus | `http://localhost:9090` | Metrics server |

Verifikasi aplikasi:

```bash
curl http://localhost:8080/health
```

Response:

```text
ok
```

Untuk menghentikan service:

```bash
docker compose down
```

Gunakan `docker compose down -v` jika volume database juga ingin dihapus.

## Menjalankan secara lokal

Jalankan dependency terlebih dahulu:

```bash
docker compose up -d postgres pgbouncer rabbitmq
```

Salin konfigurasi environment:

```bash
cp .env.example .env
```

Pastikan `DATABASE_URL` dan `RABBIT_MQ_URL` pada `.env` sesuai dengan dependency lokal, lalu jalankan aplikasi:

```bash
cargo run
```

Aplikasi akan menjalankan migrasi database secara otomatis dan listen pada `HOST:PORT` yang ditentukan di `.env`.

## Konfigurasi environment

| Variable | Wajib | Default pada contoh | Keterangan |
| --- | --- | --- | --- |
| `DATABASE_URL` | Ya | `postgres://postgres:postgres@localhost:6432/task_forge` | Connection string aplikasi melalui PgBouncer |
| `MIGRATION_DATABASE_URL` | Tidak | `postgres://postgres:postgres@localhost:5432/task_forge` | Koneksi langsung PostgreSQL untuk migrasi; jika tidak diset, menggunakan `DATABASE_URL` |
| `HOST` | Ya | `0.0.0.0` | Host HTTP server |
| `PORT` | Ya | `8080` | Port HTTP server |
| `RUST_LOG` | Tidak | `task_forge=debug` | Level logging Rust |
| `RABBIT_MQ_URL` | Ya | `amqp://task_forge:task_forge@localhost:5672/task_forge` | Connection string RabbitMQ |
| `RABBIT_MQ_EXCHANGE` | Ya | `task_forge` | Nama exchange RabbitMQ |
| `EMAIL_WORKER_CONSUMERS` | Tidak | `2` | Jumlah email consumer per instance, dari 1 sampai 255 |
| `EMAIL_WORKER_MAX_IN_FLIGHT` | Tidak | `32` | Batas job email bersamaan per consumer dan prefetch RabbitMQ, dari 1 sampai 65535 |
| `TASK_WORKER_CONSUMERS` | Tidak | `2` | Jumlah task consumer per instance, dari 1 sampai 255 |
| `TASK_WORKER_MAX_IN_FLIGHT` | Tidak | `32` | Batas job task bersamaan per consumer dan prefetch RabbitMQ, dari 1 sampai 65535 |

Contohnya, `EMAIL_WORKER_CONSUMERS=2` dan `EMAIL_WORKER_MAX_IN_FLIGHT=32`
mengizinkan maksimal 64 job email aktif per Pod. Dengan dua Pod, batas totalnya
128 job. Nilai harus berupa bilangan bulat positif; ubah environment lalu restart
aplikasi agar konfigurasi baru dipakai.

PgBouncer menggunakan transaction pooling dengan default 20 koneksi backend,
maksimal 50 koneksi backend per database, dan prepared statement tracking aktif.
Ketika `DATABASE_URL` melewati transaction pooling, set `MIGRATION_DATABASE_URL`
langsung ke PostgreSQL karena SQLx migration memakai session advisory lock.

## API

### Health check

```http
GET /health
```

### Metrics

```http
GET /metrics
```

Endpoint ini mengembalikan metrics dalam format Prometheus, termasuk jumlah request dan durasi request HTTP.

### Membuat task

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

Field yang tersedia:

| Field | Tipe | Wajib | Keterangan |
| --- | --- | --- | --- |
| `payload` | JSON object/value | Ya | Data yang diproses worker |
| `registry_name` | String | Ya | Worker tujuan; `email_worker` tersedia pada konfigurasi worker saat ini |
| `webhook_url` | String | Ya | URL callback task |
| `status` | String | Ya | Status awal, biasanya `Queue` |

Response sukses:

```json
{
  "id": "019..."
}
```

Contoh menggunakan cURL:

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

## Pengujian

Jalankan unit/integration test Rust:

```bash
cargo test
```

Jalankan integration test HTTP Node.js. Aplikasi dan dependency harus sudah aktif:

```bash
npm install
npm run test:node
```

Gunakan `BASE_URL` untuk menguji instance lain:

```bash
BASE_URL=http://localhost:8080 npm run test:node
```

Jalankan load test k6. Secara default, script menggunakan LoadBalancer
`http://192.168.139.2:8080` dan mode `create` (`POST /task/create`).

```bash
k6 run k6/task-create.js
```

Base URL dapat diubah dengan environment variable:

```bash
BASE_URL=http://localhost:8080 k6 run k6/task-create.js
```

Mode yang tersedia:

| Mode | Endpoint | Keterangan |
| --- | --- | --- |
| `create` | `POST /task/create` | PostgreSQL + publish RabbitMQ |
| `rabbit` | `POST /task/create` | Alias test PostgreSQL + RabbitMQ |
| `batch-rabbit` | `POST /task/create` | Batch PostgreSQL lalu publish satu message per task |
| `create-db` | `POST /task/create-db` | PostgreSQL saja |
| `postgres` | `POST /task/create-db` | Alias test PostgreSQL saja |
| `detail` | `GET /task/:id` | Membaca detail task; membutuhkan `TASK_ID` |
| `health` | `GET /health` | Test health endpoint saja |

Untuk test steady load 1.000 request/detik selama 60 detik:

```bash
MODE=create \
STEADY_LOAD=true \
TARGET_RPS=1000 \
STAGE_DURATION=60s \
PREALLOCATED_VUS=2000 \
MAX_VUS=5000 \
HTTP_TIMEOUT=30s \
k6 run k6/task-create.js
```

Contoh test PostgreSQL saja:

```bash
MODE=postgres STEADY_LOAD=true TARGET_RPS=1000 STAGE_DURATION=60s \
  PREALLOCATED_VUS=2000 MAX_VUS=5000 HTTP_TIMEOUT=30s \
  k6 run k6/task-create.js
```

Contoh test PostgreSQL + RabbitMQ:

```bash
MODE=rabbit STEADY_LOAD=true TARGET_RPS=1000 STAGE_DURATION=60s \
  PREALLOCATED_VUS=2000 MAX_VUS=5000 HTTP_TIMEOUT=30s \
  k6 run k6/task-create.js
```

Contoh test batch PostgreSQL lalu publish RabbitMQ:

```bash
MODE=batch-rabbit STEADY_LOAD=true TARGET_RPS=1000 STAGE_DURATION=60s \
  PREALLOCATED_VUS=2000 MAX_VUS=5000 HTTP_TIMEOUT=30s \
  k6 run k6/task-create.js
```

Contoh test detail dan health:

```bash
MODE=detail TASK_ID=<TASK_ID> STEADY_LOAD=true TARGET_RPS=1000 \
  STAGE_DURATION=60s PREALLOCATED_VUS=2000 MAX_VUS=5000 \
  HTTP_TIMEOUT=30s k6 run k6/task-create.js

MODE=health STEADY_LOAD=true TARGET_RPS=1000 STAGE_DURATION=60s \
  PREALLOCATED_VUS=1500 MAX_VUS=5000 HTTP_TIMEOUT=30s \
  k6 run k6/task-create.js
```

Batch terjadi di writer aplikasi, bukan di k6: k6 tetap mengirim request
individual, lalu aplikasi mengelompokkan write PostgreSQL sesuai konfigurasi
batch writer. Periksa `dropped_iterations`, p95, p99, dan error rate. Jumlah
request yang diterima API dan jumlah job yang selesai diproses worker diukur
terpisah.

## Deployment Kubernetes

Manifest Kubernetes tersedia pada folder [`k8s/`](k8s/). Panduan deployment lokal, termasuk import image ke k3s dan port-forward, tersedia di [`k8s/README.md`](k8s/README.md).

Contoh perintah utama:

```bash
docker build -t task-forge:local .
kubectl apply -k k8s/
kubectl -n task-forge rollout status deployment/task-forge
kubectl -n task-forge get pods,svc
```

Sebelum deployment, ganti secret placeholder pada `k8s/namespace-secrets.yaml` dan password Grafana pada `k8s/monitoring.yaml`.

## Struktur project

```text
.
├── migrations/       # Migrasi PostgreSQL
├── monitoring/       # Konfigurasi Prometheus dan dashboard
├── k8s/               # Manifest Kubernetes dan Kustomize
├── k6/                # Skenario load test
├── tests/node/        # Integration test HTTP
├── src/
│   ├── config/        # Konfigurasi aplikasi dan database
│   ├── core/          # Abstraksi worker, consumer, dan publisher
│   ├── infra/         # Integrasi RabbitMQ
│   ├── routes/        # HTTP routes
│   ├── usecase/       # Business logic task
│   ├── workers/       # Implementasi worker
│   └── utils/         # Error handling dan helper
├── Dockerfile
├── docker-compose.yml
└── Cargo.toml
```

## Status task

Task menggunakan status berikut:

- `Queue`: menunggu diproses.
- `Success`: berhasil diproses.
- `Failed`: proses gagal.
- `Dlq`: masuk dead-letter state setelah retry habis.

## Kontribusi

1. Buat branch baru dari branch utama.
2. Implementasikan perubahan beserta test yang relevan.
3. Jalankan `cargo fmt`, `cargo clippy`, dan `cargo test`.
4. Buat pull request dengan deskripsi perubahan dan cara verifikasinya.

## Lisensi

Lisensi project belum ditentukan. Tambahkan file `LICENSE` jika project akan dipublikasikan atau digunakan oleh pihak lain.
