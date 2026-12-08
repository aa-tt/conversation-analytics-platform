# Conversational Analytics Platform

The first runnable slice accepts conversation events over HTTP and publishes
them to a Kafka-compatible Redpanda topic. Customer IDs are used as Kafka
keys, preserving per-customer partition ordering. Event IDs are required so
clients can identify retries; durable API-level deduplication is not part of
this first slice.

## Local development

Requires Python 3.11 or later.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev,analytics]"
python -m pytest
```

The `analytics` extra installs DuckDB and PyArrow for local analytical SQL and
Parquet work. The Spark Kubernetes image already includes PySpark. The optional
`processing` extra is for local Spark work and requires a compatible Python
version and Java 17. For only the current API and tests, install `.[dev]`
instead.

The API listens on port 8000. It expects Redpanda at `redpanda:9092` by
default; set `KAFKA_BOOTSTRAP_SERVERS` and optionally `KAFKA_TOPIC` to override
those settings. `POST /conversation/event` returns `202` after broker
acknowledgment, `503` when the broker cannot accept the event, and `422` for
invalid input. Readiness checks broker connectivity at `/health/ready`. The
optional Airflow deployment includes a manually triggered Spark batch demo
that reads the current `conversation-events` topic and aggregates by customer;
see [setup.md](setup.md) for its connector and replay limitations.

## Rancher Desktop Kubernetes

For the full Windows-first installation, deployment, verification, and
pipeline roadmap, see [setup.md](setup.md). For the end-to-end flow, target
Bronze/Silver/Gold design, and implementation status, see [design.md](design.md).

Install Rancher Desktop and enable its Kubernetes cluster. For this 16 GB RAM
machine, allocate at least 8 GB to the Kubernetes VM before starting the full
local stack; it includes the optional services and can use substantial memory.
See [setup.md](setup.md) for the one-time local Secret setup, resource
requirements, and how to stop the stack without deleting persistent data.

After completing the one-time namespace and Secret setup in [setup.md](setup.md),
build the image into Rancher Desktop's Kubernetes containerd namespace and
apply the complete stack with one command:

```powershell
nerdctl --namespace k8s.io build -t conversation-analytics-api:dev .
kubectl apply -k deploy/kubernetes
kubectl -n conversation-analytics wait --for=condition=Ready pod -l app=redpanda --timeout=180s
kubectl -n conversation-analytics wait --for=condition=Available deployment/conversation-analytics-api --timeout=180s
kubectl -n conversation-analytics port-forward service/conversation-analytics-api 8000:8000
```

Open `http://localhost:8000/docs`; Prometheus-format metrics are exposed at
`/metrics`. In Rancher Desktop, inspect the `conversation-analytics`
namespace, the Redpanda StatefulSet, and the API Deployment. To reset this
local demo and its broker data, run
`kubectl delete namespace conversation-analytics`.

To stop the workloads while keeping the namespace and persistent data, run
`kubectl -n conversation-analytics scale deployments,statefulsets --all --replicas=0; kubectl -n conversation-analytics delete jobs --all`.
Reapply `kubectl apply -k deploy/kubernetes` to start the full stack again.

The root Kustomize configuration deploys Redpanda, the API, Redpanda Console,
PostgreSQL, Redis, SeaweedFS, Spark, Airflow, Prometheus, and Grafana together.
DuckDB and PySpark are libraries; Parquet and Iceberg are data/table formats,
not standalone Kubernetes Deployments. The infrastructure does not imply the
full production pipeline has been implemented. The Airflow/Spark demo is a
bounded Kafka consumer that prints an aggregation; it does not persist
Bronze/Silver/Gold data or commit offsets.

See [validate.md](./validate.md) for local deployment checks, expected
results, screenshot checkpoints, and the features that still need
end-to-end implementation.

## API example

```json
{
  "event_id": "event-0001",
  "conversation_id": "conversation-123",
  "customer_id": "customer-456",
  "message": "I need help with my bill",
  "timestamp": "2026-12-07T10:00:00Z"
}
```
