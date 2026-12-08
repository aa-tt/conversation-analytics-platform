# Project Guidance

## Purpose

Build a local, Kubernetes-oriented conversational analytics platform from the
concept in `docs/concept-conversational-analytics-platform.md`. Prefer a
working, testable vertical slice over placeholder services.

## Local Resource Budget

The target developer machine has 16 GB RAM and approximately 109 GB free disk.
Keep the default local stack small, bound container resources and persistent
volumes, and make optional or batch-oriented services opt-in. Do not run both
Kafka and Redpanda, or duplicate Spark and PySpark: use Redpanda's Kafka API
and PySpark on Spark. DuckDB is an embedded query engine and Parquet is a file
format, not services to deploy.

## Architecture

- Python/FastAPI provides ingestion and query APIs.
- Redpanda provides the Kafka-compatible event log.
- Preserve event identity and customer-key ordering at ingestion.
- Add PostgreSQL, Redis, object storage, Spark/PySpark, Iceberg, Airflow, and
  observability components when an implemented feature needs them. Keep their
  Kubernetes resources separately configurable.
- Use Kubernetes manifests that work with Rancher Desktop's local cluster.

## Engineering Practices

- Keep application code typed, configuration environment-based, and errors
  explicit.
- Add focused tests for behavior and edge cases.
- Do not put credentials or production secrets in manifests.
- Document local setup, resource usage, and how to run tests alongside
  implementation changes.
- Prefer small, composable Kubernetes resources and health probes.
