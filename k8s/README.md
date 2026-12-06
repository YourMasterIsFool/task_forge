# Kubernetes deployment

This is a simple local setup where Kubernetes runs only the application.
PostgreSQL, PgBouncer, and RabbitMQ run outside Kubernetes through
`docker-compose.dependencies.yaml`, with persistent Docker volumes.

Build and publish the application image as `task-forge:detail-metrics-v1`, or replace the
image in `app.yaml` with your registry image.

```bash
docker compose -f docker-compose.dependencies.yaml up -d
docker build -t task-forge:detail-metrics-v1 .
docker save task-forge:detail-metrics-v1 | docker exec -i <orbstack-k8s-container> /bin/ctr -n k8s.io images import -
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

The passwords in `docker-compose.dependencies.yaml` must match the passwords
in `namespace-secrets.yaml`. Change both before deploying outside a local test.

OrbStack exposes the host to Kubernetes containers as `host.docker.internal`.
The app connects to PgBouncer on `host.docker.internal:6432` and RabbitMQ on
`host.docker.internal:5673`. PostgreSQL is exposed on host port `15432` and
RabbitMQ management on `15673` for host-side inspection.

The kustomization includes only namespace/secrets and the application. Apply
monitoring separately to install Prometheus and Grafana, then open Grafana
through a local port-forward:

```bash
kubectl apply -f k8s/monitoring.yaml
kubectl -n task-forge port-forward svc/grafana 3000:3000
```

Open `http://localhost:3000` and sign in with `admin` and
`change-me-grafana-password`. The `Task Forge Kubernetes` dashboard is
provisioned automatically and includes pod CPU/memory, request rate, and p95
latency. Change the Grafana password in `monitoring.yaml` before sharing it.

This setup does not provide database or RabbitMQ failover/replication.

CPU and memory panels use kubelet `/metrics/resource`, scraped through the
Kubernetes API by the `kubernetes-resource` Prometheus job. This works on
OrbStack where `/metrics/cadvisor` may omit container CPU/memory metrics.
Provision the dashboard ConfigMap before opening Grafana:

```bash
kubectl -n task-forge create configmap grafana-dashboard-task-forge \
  --from-file=task-forge-dashboard.json=k8s/task-forge-dashboard.json \
  --dry-run=client -o yaml | kubectl apply -f -
```

After changing the Prometheus configuration, update its ConfigMap and reload
Prometheus without restarting it (its metrics storage is ephemeral):

```bash
kubectl apply -f k8s/monitoring.yaml
kubectl -n task-forge exec deployment/prometheus -- \
  wget -qO- --post-data='' http://localhost:9090/-/reload
```
