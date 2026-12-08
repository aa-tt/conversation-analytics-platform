# Conversational Analytics Pipeline Design

This document shows both the **working local slice** and the **target
analytics pipeline**. Solid green boxes are implemented. Dashed gray boxes
are planned and must not be mistaken for running features.

## End-to-end flow

```mermaid
flowchart LR
    subgraph INGEST["1. Event ingestion - implemented"]
        direction LR
        client["Chat application / producer"]
        api["FastAPI<br/>POST /conversation/event<br/>validate and publish"]
        topic[("Redpanda<br/>conversation-events")]
        client --> api --> topic
    end

    subgraph DEMO["2. Current Airflow and Spark demo - implemented"]
        direction LR
        trigger["Manual Airflow trigger<br/>schedule=None"]
        operator["Airflow task<br/>submit_spark_demo"]
        job["Kubernetes Job<br/>spark-submit client driver"]
        demo["Spark batch on standalone cluster<br/>read topic, validate, aggregate"]
        result["Task logs<br/>customer event counts"]
        trigger --> operator --> job --> demo --> result
    end
    topic --> demo

    subgraph TARGET["3. Target durable analytics pipeline - planned"]
        direction LR
        dag["Airflow DAG<br/>schedule, retries, dependencies"]
        subgraph TASKS["DAG processing steps"]
            direction LR
            consume["Spark task<br/>consume with tracked offsets"]
            bronze[("Bronze<br/>raw Parquet on SeaweedFS")]
            silverSql["DuckDB SQL<br/>clean, validate, deduplicate"]
            silver[("Silver<br/>standardized Parquet on SeaweedFS")]
            goldSql["DuckDB SQL<br/>business aggregates"]
            gold[("Gold<br/>aggregate Parquet on SeaweedFS")]
            consume --> bronze --> silverSql --> silver --> goldSql --> gold
        end
        dag -. orchestrates .-> consume
    end
    topic --> consume

    subgraph SERVING["4. Analytics serving - planned"]
        direction LR
        query["FastAPI analytics API<br/>DuckDB queries Gold data"]
        dashboard["Conversation analytics<br/>dashboard UI"]
        query --> dashboard
    end
    gold --> query

    subgraph OBS["Operational observability - optional infrastructure"]
        direction LR
        metrics["API, Redpanda, and<br/>Spark metrics"]
        prometheus["Prometheus"]
        grafana["Grafana operations<br/>dashboard"]
        metrics -. scrape .-> prometheus --> grafana
    end
    api -. "/metrics" .-> metrics
    topic -. broker metrics .-> metrics
    demo -. Spark metrics .-> metrics

    classDef implemented fill:#e8f5e9,stroke:#388e3c,color:#111;
    classDef planned fill:#f5f5f5,stroke:#666,stroke-dasharray:5 5,color:#111;
    classDef optional fill:#fff8e1,stroke:#b28704,color:#111;
    class client,api,topic,trigger,operator,job,demo,result implemented;
    class dag,consume,bronze,silverSql,silver,goldSql,gold,query,dashboard planned;
    class metrics,prometheus,grafana optional;
```

The current demo and the target durable pipeline are separate branches from
Redpanda. The demo does **not** create Bronze, Silver, or Gold data. The
optional Grafana dashboard is for platform operations; it is not the planned
conversation analytics dashboard.

## Pipeline steps

### 1. Produce and ingest conversation events — implemented

The client sends a JSON event to `POST /conversation/event`. The API validates
`event_id`, `conversation_id`, `customer_id`, `message`, and a timezone-aware
`timestamp`, then publishes the event to Redpanda. It uses `customer_id` as
the Kafka key to preserve per-customer partition ordering. The API returns
`202` after broker acknowledgment, `422` for invalid input, and `503` if the
broker cannot accept the event.

The API currently has no authentication or durable API-level duplicate
suppression. Producer idempotence does not provide end-to-end deduplication
across client retries.

### 2. Store the event stream — implemented

Redpanda exposes Kafka-compatible access through the `conversation-events`
topic. The API and broker are part of the current runnable ingestion path.
Spark and Airflow connect to the broker inside the Kubernetes namespace.

### 3. Run the current Airflow/Spark demo — implemented, not durable

The manually triggered `spark_conversation_demo` DAG contains a
`submit_spark_demo` task. That task creates a namespace-scoped Kubernetes Job
and monitors it. The Job runs `spark-submit` in client mode against the Spark
standalone cluster.

The Spark application reads the topic as a bounded batch, from the earliest
available offset through the latest offset at the start of the run. It
validates event fields and prints event counts by customer to the Airflow task
log. The Spark application is also visible in the Spark master UI while
running or after completion.

This is a demo path only: it does not commit offsets, maintain checkpoints,
deduplicate retries, write Parquet, or persist results. Re-running it reads
the same available records again. It requires at least one valid event and
cluster access to Maven Central to resolve the Spark Kafka connector.

### 4. Build the target Bronze, Silver, and Gold data — planned

The target Airflow DAG will coordinate dependent processing tasks. Airflow
orchestrates and monitors these tasks; it is not the data store or query
engine.

1. **Spark to Bronze:** consume a bounded or incremental range from Kafka,
   validate the source schema, and persist the original event plus source
   metadata as partitioned Parquet. Track offsets/checkpoints so retries and
   replay have explicit semantics. The planned local object-store target is
   SeaweedFS; the existing optional SeaweedFS deployment is not yet wired to
   this pipeline.
2. **DuckDB Bronze to Silver:** read Bronze Parquet, normalize timestamps and
   fields, apply quality checks, deduplicate on `event_id`, and apply
   appropriate PII handling. Write standardized records as Parquet. Iceberg
   can be introduced when a catalog and table-management workflow are
   implemented.
3. **DuckDB Silver to Gold:** build query-ready aggregates such as
   conversation counts and duration by customer, agent, or time window.
   Store stable, documented result schemas for serving.
4. **Validate and publish:** have the DAG verify expected outputs and data
   quality before considering a run successful and making the Gold data
   available to the query layer.

These are design steps, not current Airflow tasks. DuckDB is an embedded
query engine and Parquet/Iceberg are data formats/table formats; none is a
standalone Kubernetes service.

### 5. Serve analytics to a dashboard — planned

The planned analytics API will query Gold data, initially with DuckDB, and
expose stable business endpoints to a dashboard UI. The current FastAPI
`/metrics` endpoint is for Prometheus instrumentation; it does not return
conversation analytics. No business analytics API or dashboard UI is currently
implemented.

### 6. Observe platform health — optional infrastructure

The optional Prometheus configuration scrapes API, Redpanda, and Spark
master/worker metrics. Grafana provides an operational view of those metrics.
Spark job and executor metrics require a running Spark application. These
operational metrics are separate from Gold business analytics.

## Implementation status

| Area | Current state |
| --- | --- |
| FastAPI ingestion to Redpanda | Implemented |
| Manual Airflow DAG and bounded Kafka-to-Spark demo | Implemented; output is task logs only |
| SeaweedFS object storage | Optional deployment; not integrated with the demo |
| Bronze Parquet and replay/checkpoint handling | Planned |
| DuckDB Silver/Gold transformations | Planned |
| Iceberg catalog and tables | Planned |
| Business analytics API and dashboard UI | Planned |
| Prometheus and Grafana operations metrics | Optional infrastructure; metrics are scraped |

For deployment and local execution steps, see [setup.md](./setup.md). For
smoke checks and expected validation results, see [validate.md](./validate.md).
The original goals and domain requirements are in
[docs/concept-conversational-analytics-platform.md](./docs/concept-conversational-analytics-platform.md).
