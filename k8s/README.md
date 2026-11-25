# Kubernetes deployment

This is a simple local setup where Kubernetes runs only the application.
PostgreSQL, PgBouncer, and RabbitMQ run outside Kubernetes through
`docker-compose.dependencies.yaml`, with persistent Docker volumes.

Build and publish the application image as `task-forge:local`, or replace the
image in `app.yaml` with your registry image.

```bash
docker compose -f docker-compose.dependencies.yaml up -d
docker build -t task-forge:local .
docker save task-forge:local | docker exec -i <orbstack-k8s-container> /bin/ctr -n k8s.io images import -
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
`host.docker.internal:5672`. PostgreSQL is exposed on host port `15432` and
RabbitMQ management on `15672` for host-side inspection.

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
