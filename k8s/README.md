# Kubernetes deployment

This is a simple local setup without database or RabbitMQ operators. PostgreSQL
and RabbitMQ each run as one StatefulSet replica with persistent storage.
PgBouncer runs as a single Deployment in transaction pooling mode. Application
queries use its Service, and SQLx migrations connect directly to PostgreSQL.

Build and publish the application image as `task-forge:local`, or replace the
image in `app.yaml` with your registry image.

```bash
docker build -t task-forge:local .
docker save task-forge:local | docker exec -i kiri-k8s k3s ctr -n k8s.io images import -
kubectl apply -k k8s/
kubectl -n task-forge rollout status deployment/task-forge
kubectl -n task-forge get pods,svc
```

The application service is available inside the cluster at
`task-forge.task-forge.svc:8080`. For local testing:

```bash
kubectl -n task-forge port-forward svc/task-forge 8080:8080
curl http://localhost:8080/health
```

Replace `change-me-db-password` and `change-me-rabbitmq-password` in
`namespace-secrets.yaml` before deploying.

Grafana is included in the kustomization. After applying it, open Grafana
through a local port-forward:

```bash
kubectl -n task-forge port-forward svc/grafana 3000:3000
```

Open `http://localhost:3000` and sign in with `admin` and
`change-me-grafana-password`. The `Task Forge Kubernetes` dashboard is
provisioned automatically and includes pod CPU/memory, request rate, and p95
latency. Change the Grafana password in `monitoring.yaml` before sharing it.

This setup does not provide database or RabbitMQ failover/replication.
