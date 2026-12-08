# Local Platform Validation Guide

This guide validates the current Rancher Desktop deployment against the
[platform concept](./docs/concept-conversational-analytics-platform.md).
Provision the cluster first by following [setup.md](./setup.md).

**Important scope:** the implemented application path is FastAPI ingestion to
Redpanda. The optional Airflow DAG submits a bounded Spark batch that reads
`conversation-events` and prints a customer-level aggregation. PostgreSQL,
Redis, SeaweedFS, and most analytics features remain development infrastructure;
the Spark demo does not persist Bronze/Silver/Gold data or commit Kafka
offsets. A healthy pod is not proof that the full pipeline, AI enrichment, or
dashboard features in the concept are implemented.
These are local development checks; do not expose the services publicly.

## 1. Prepare the validation session

Run these commands in PowerShell from the project root. Use synthetic test
events only. Keep each `kubectl port-forward` running in its own PowerShell
window; stop it with **Ctrl+C** when finished.
The host-side port is the number before the colon; these commands use
alternate ports to avoid common local conflicts.

```powershell
Set-Location C:\Users\ianun\code\conversation-analytics-platform
$Namespace = "conversation-analytics"
New-Item -ItemType Directory -Force .\validation-evidence | Out-Null
```

For screenshots, use **Win+Shift+S** and save the captures in
`.\validation-evidence\` using the filenames listed below. Capture command
results or application pages, never passwords, tokens, or real customer
messages.

## 2. Validate Kubernetes and resource health

```powershell
kubectl config current-context
kubectl get nodes -o wide
kubectl -n $Namespace get pods -o wide
kubectl -n $Namespace get deployments,statefulsets
kubectl -n $Namespace get services
kubectl -n $Namespace get pvc
kubectl top nodes
kubectl -n $Namespace top pods --sort-by=memory
```

**Pass when:** the context is `rancher-desktop`, the node is `Ready`, deployed
pods show `Running` and ready containers, and active claims are `Bound`.
Monitor RAM before running Spark jobs; Airflow is the largest idle consumer.
`kubectl top` requires the cluster metrics API to be available.

The old `data-minio-0` claim may still appear from the failed MinIO attempt. It
is intentionally retained, is not used by SeaweedFS, and should not be deleted
as part of routine validation.

**Screenshot:** `01-cluster-health.png` — node, pod readiness, and PVC status.

## 3. Validate the ingestion API

In PowerShell window 1:

```powershell
kubectl -n $Namespace port-forward service/conversation-analytics-api 8000:8000
```

In PowerShell window 2:

```powershell
Invoke-RestMethod http://localhost:8000/health/live
Invoke-RestMethod http://localhost:8000/health/ready
Start-Process http://localhost:8000/docs
```

Both health endpoints should report a healthy status; `/docs` should show the
OpenAPI page.

Send a synthetic event and check the HTTP status and response:

```powershell
$eventId = "validate-$([guid]::NewGuid().ToString('N'))"
$payload = @{
    event_id = $eventId
    conversation_id = "validation-conversation"
    customer_id = "validation-customer"
    message = "Synthetic validation message about a billing question."
    timestamp = [DateTime]::UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
} | ConvertTo-Json

$response = Invoke-WebRequest `
    -Method Post `
    -Uri http://localhost:8000/conversation/event `
    -ContentType "application/json" `
    -Body $payload `
    -UseBasicParsing
$response.StatusCode
$response.Content
```

**Pass when:** the response is HTTP `202` and contains the generated
`event_id` with status `accepted`.

Check schema validation separately; this intentionally invalid synthetic
request must return HTTP `422` because its timestamp has no timezone:

```powershell
$invalidPayload = @{
    event_id = "validate-invalid"
    conversation_id = "validation-conversation"
    customer_id = "validation-customer"
    message = "Synthetic invalid timestamp"
    timestamp = "2026-12-08T01:00:00"
} | ConvertTo-Json

$status = 0
try {
    $invalidResponse = Invoke-WebRequest `
        -Method Post `
        -Uri http://localhost:8000/conversation/event `
        -ContentType "application/json" `
        -Body $invalidPayload `
        -UseBasicParsing `
        -ErrorAction Stop
    $status = [int]$invalidResponse.StatusCode
} catch {
    if ($_.Exception.Response) {
        $status = [int]$_.Exception.Response.StatusCode
    } else {
        throw
    }
}
if ($status -ne 422) {
    throw "Expected HTTP 422, received HTTP $status"
}
Write-Output "Invalid timestamp correctly returned HTTP $status."
```

**Screenshot:** `02-api-validation.png` — `/docs`, health responses, and the
successful `202` response. Do not include any credentials.

## 4. Validate Redpanda and event publication

The API publishes to `conversation-events` and uses `customer_id` as the Kafka
record key.

```powershell
kubectl -n $Namespace exec redpanda-0 -- rpk cluster health
kubectl -n $Namespace exec redpanda-0 -- rpk topic list
kubectl -n $Namespace exec redpanda-0 -- rpk topic consume conversation-events --num 1 --offset=-1
```

Run the consumer command immediately after the successful API request in step
3. It reads the newest record. **Pass when:** Redpanda reports a healthy
cluster, the topic exists, and the consumed record contains the same `event_id`
and `customer_id` as the API request. The record key should be the
`customer_id`.

Redpanda Console provides the topic/message UI. In another PowerShell window:

```powershell
kubectl -n $Namespace port-forward service/redpanda-console 8082:8080
Start-Process http://localhost:8082
```

**Pass when:** the UI loads and shows `conversation-events`. The Console
connects to Redpanda's Kafka and Admin APIs; it is local-only and has no login.

**Screenshot:** `03-redpanda-console.png` — topic list and broker status.

## 5. Validate SeaweedFS, PostgreSQL, and Redis

### SeaweedFS S3 API

In PowerShell window 1:

```powershell
kubectl -n $Namespace port-forward service/seaweedfs 8333:8333 9333:9333
```

In PowerShell window 2, sign a read-only S3 bucket-list request using the
credential stored in Kubernetes:

```powershell
$encodedSecret = kubectl -n $Namespace get secret seaweedfs-s3-credentials -o 'jsonpath={.data.secret-key}'
$env:AWS_ACCESS_KEY_ID = "localadmin"
$env:AWS_SECRET_ACCESS_KEY = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encodedSecret))
$s3Credential = "$($env:AWS_ACCESS_KEY_ID):$($env:AWS_SECRET_ACCESS_KEY)"

curl.exe --silent --show-error `
    --aws-sigv4 "aws:amz:us-east-1:s3" `
    --user $s3Credential `
    -w "`nHTTP %{http_code}`n" `
    http://localhost:8333/

(Invoke-WebRequest -Uri http://localhost:9333/ -UseBasicParsing).StatusCode
Remove-Item Env:\AWS_ACCESS_KEY_ID
Remove-Item Env:\AWS_SECRET_ACCESS_KEY
```

**Pass when:** the signed S3 request returns HTTP `200` with an XML bucket-list
response, and the master UI returns HTTP `200`. The S3 endpoint inside the
cluster is `http://seaweedfs:8333`.

### PostgreSQL and Redis

```powershell
kubectl -n $Namespace exec postgres-0 -- pg_isready -U conversation_analytics -d conversation_analytics
kubectl -n $Namespace exec redis-0 -- redis-cli ping
```

**Pass when:** PostgreSQL reports it is accepting connections and Redis
returns `PONG`. These checks verify service availability only; the current API
does not persist to PostgreSQL or use Redis for rate limiting.

**Screenshot:** `04-storage-services.png` — successful SeaweedFS, PostgreSQL,
and Redis checks. Do not capture the decoded S3 secret.

## 6. Validate Spark, Airflow, and local DuckDB/Parquet

### Spark

```powershell
kubectl -n $Namespace rollout status deployment/spark-master --timeout=180s
kubectl -n $Namespace rollout status deployment/spark-worker --timeout=180s
kubectl -n $Namespace port-forward service/spark-master 18080:8080
```

Open `http://localhost:18080` in a browser. **Pass when:** the master UI loads
and shows the worker as alive. The Airflow demo below submits a bounded Spark
batch that reads `conversation-events` from Redpanda.

The metrics servlet is enabled on both services. Check the master endpoint:

```powershell
(Invoke-WebRequest -Uri http://localhost:18080/metrics/master/prometheus -UseBasicParsing).StatusCode
```

For the worker endpoint, forward its UI port in another PowerShell window and
check the metrics path:

```powershell
kubectl -n $Namespace port-forward service/spark-worker 18081:8081
```

```powershell
(Invoke-WebRequest -Uri http://localhost:18081/metrics/prometheus -UseBasicParsing).StatusCode
```

Both should return HTTP `200`. Spark job/executor metrics require a running
job; these checks cover the current master and worker.

### Airflow-triggered Spark demo

Wait for the Airflow StatefulSet to become ready and confirm the DAG is
discovered before triggering it:

```powershell
kubectl -n $Namespace rollout status statefulset/airflow --timeout=600s
kubectl -n $Namespace exec airflow-0 -c airflow -- airflow dags list
```

The DAG list should include `spark_conversation_demo`.

First, make sure at least one event is in Redpanda. With the API port-forward
from step 3 still running, post a fresh event:

```powershell
$sparkEvent = @{
    event_id = "spark-demo-$([guid]::NewGuid().ToString('N'))"
    conversation_id = "spark-demo-conversation"
    customer_id = "spark-demo-customer"
    message = "Synthetic event for the Airflow and Spark Kafka demo."
    timestamp = [DateTime]::UtcNow.ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
} | ConvertTo-Json

Invoke-RestMethod `
    -Method Post `
    -Uri http://localhost:8000/conversation/event `
    -ContentType "application/json" `
    -Body $sparkEvent
```

The DAG reads existing records from the earliest topic offset through the
latest offset at the start of its run. Re-running it therefore re-reads those
records; this demo does not commit offsets or write a durable output table.
The job resolves the Spark Kafka connector from Maven Central, so the cluster
needs outbound network access.

Forward the Airflow UI in another PowerShell window:

```powershell
kubectl -n $Namespace port-forward service/airflow 18082:8080
```

Open `http://localhost:18082`, unpause `spark_conversation_demo` if it is
paused, then trigger a DAG run. In the Airflow UI, open the run's
`submit_spark_demo` task log. It should finish successfully and show the
consumed event count and aggregation output for `spark-demo-customer`.

While the DAG is running, refresh the Spark master UI at
`http://localhost:18080`. The application appears under active applications
while running and under completed applications after it finishes. You can
also inspect the Kubernetes Job and submit pod:

```powershell
kubectl -n $Namespace get jobs,pods -l app.kubernetes.io/name=spark-conversation-demo
```

The completed Job is automatically removed after one hour.

**Screenshots:** `05-spark-ui-dag-submitted-job.png` — Spark master showing
the running demo; `05-spark-ui-dag-completed-job.png` — the completed
application; `06-airflow-dag.png` — the triggered Airflow DAG.

### Airflow

With the Airflow UI port-forward from the previous section running, check its
health endpoint and open the UI:

```powershell
Invoke-RestMethod http://localhost:18082/health
Start-Process http://localhost:18082
```

Use the local admin credentials from Airflow startup logs if prompted:

```powershell
kubectl -n $Namespace logs statefulset/airflow
```

**Pass when:** the health endpoint responds, the UI loads, and
`airflow dags list` includes `spark_conversation_demo`. The Airflow-triggered
Spark demo is validated by the successful run described above.

If the pod is `Running` but not `Ready`, inspect its state and confirm whether
the Service has a ready endpoint before troubleshooting the local port:

```powershell
kubectl -n $Namespace get pod airflow-0
kubectl -n $Namespace get endpoints airflow
kubectl -n $Namespace describe pod airflow-0
kubectl -n $Namespace logs airflow-0 -c airflow --tail=200
```

If it has restarted, inspect the previous container's logs:

```powershell
kubectl -n $Namespace logs airflow-0 -c airflow --previous --tail=200
```

The Service endpoint is populated only when the pod passes its `/health`
readiness probe. If the Service has no endpoint, its port-forward can fail
with connection refused. A direct pod port-forward also requires a webserver
listening on port 8080. Allow the startup probe time to complete; if the pod
remains unready, use its logs and events to find the cause before restarting
or deleting it. Airflow logs may contain local credentials; do not share
unredacted output.

**Screenshot:** `06-airflow.png` — Airflow DAG and successful task, with no
credentials visible.

### DuckDB and Parquet

DuckDB and Parquet are libraries/formats, not Kubernetes services. With the
project virtual environment installed, run this temporary-file smoke test; it
writes and reads a synthetic Parquet file, then removes the temporary
directory:

```powershell
@'
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

with TemporaryDirectory() as temp_dir:
    parquet_path = (Path(temp_dir) / "validation.parquet").as_posix()
    table = pa.table({
        "event_id": ["validation-1"],
        "customer_id": ["validation-customer"],
    })
    pq.write_table(table, parquet_path)
    result = duckdb.sql(
        f"SELECT count(*) FROM read_parquet('{parquet_path}')"
    ).fetchone()
    print(result)
'@ | .\.venv\Scripts\python.exe -
```

**Pass when:** the command prints `(1,)`. This tests the local DuckDB/PyArrow
toolchain only; it does not represent a Spark-to-SeaweedFS data pipeline.

**Screenshot:** `07-duckdb-parquet.png` — successful local Parquet round-trip.

## 7. Validate Prometheus and Grafana

In PowerShell window 1:

```powershell
kubectl -n $Namespace port-forward service/prometheus 19090:9090
```

In PowerShell window 2, check scrape-target health and query API and Redpanda
metrics:

```powershell
$targets = Invoke-RestMethod "http://localhost:19090/api/v1/query?query=up"
$targets.data.result | ForEach-Object {
    "{0} {1}: {2}" -f $_.metric.job, $_.metric.instance, $_.value[1]
}

$requests = Invoke-RestMethod "http://localhost:19090/api/v1/query?query=http_requests_total"
$requests.data.result | Select-Object metric, value

$brokers = Invoke-RestMethod "http://localhost:19090/api/v1/query?query=redpanda_cluster_brokers"
$brokers.data.result | Select-Object metric, value

$records = Invoke-RestMethod "http://localhost:19090/api/v1/query?query=redpanda_kafka_records_produced_total"
$records.data.result | Select-Object metric, value

$aliveWorkers = Invoke-RestMethod "http://localhost:19090/api/v1/query?query=metrics_master_aliveWorkers_Value"
$aliveWorkers.data.result | Select-Object metric, value
```

Allow at least one 15-second scrape interval after making API requests.
**Pass when:** the API, Redpanda, Spark master, and Spark worker targets report
`1`; `redpanda_cluster_brokers` reports `1`; and the request counter includes
requests made in step 3. `metrics_master_aliveWorkers_Value` should report at
least one alive worker.

Open the Prometheus UI at `http://localhost:19090` and query `up` or
`http_requests_total`.

For Grafana, use another PowerShell window:

```powershell
kubectl -n $Namespace port-forward service/grafana 13000:3000
```

In PowerShell window 2, decode the credentials from the Kubernetes Secret:

```powershell
$encodedUser = kubectl -n $Namespace get secret grafana-credentials -o 'jsonpath={.data.admin-user}'
$encodedPassword = kubectl -n $Namespace get secret grafana-credentials -o 'jsonpath={.data.admin-password}'
$grafanaUser = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encodedUser))
$grafanaPassword = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encodedPassword))
Write-Output "Grafana username: $grafanaUser"
Write-Output "Grafana password: $grafanaPassword"
```

Open `http://localhost:13000`, sign in with those credentials, and open the
**Platform / Redpanda and Spark** dashboard. It should show Redpanda broker and
partition counts, produced-record rate, API request rate, and Spark
master/worker health. For additional metrics, open **Explore**, select the
provisioned **Prometheus** data source, and query `up`,
`redpanda_cluster_brokers`, or `redpanda_kafka_records_produced_total`. Do not
include the password in screenshots or commit it.

**Screenshot:** `08-observability.png` — Prometheus showing API, Redpanda, and
Spark targets up, plus the Grafana Redpanda and Spark dashboard. Keep
credentials out of the capture.

## 8. Run the application tests

From the project root:

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

**Pass when:** the test suite completes successfully. The focused API tests
cover event validation, acceptance, broker-unavailable behavior, readiness,
and the metrics endpoint.

**Screenshot:** `09-tests.png` — final pytest summary.

## 9. Concept features that are not yet end-to-end validations

Do not mark these as passed based only on the infrastructure being `Running`:

- **Authentication and idempotency:** no API authentication or duplicate
  suppression by `event_id` is implemented.
- **Streaming analytics:** no consumer, consumer group, PySpark streaming job,
  or message/hour/duration/sentiment aggregate is implemented.
- **Lakehouse data:** no Bronze/Silver/Gold pipeline writes data to SeaweedFS;
  no Iceberg catalog/table workflow is configured.
- **AI enrichment and query APIs:** no summary/intent service, `/agent-stats`,
  or `/conversation/{id}` endpoint is implemented.
- **PostgreSQL and Redis integration:** both services run, but application
  persistence and the concept's per-customer token-bucket rate limit are not
  implemented.
- **Airflow orchestration:** only the manually triggered
  `spark_conversation_demo` batch is implemented; scheduled workflows,
  durable outputs, and offset/checkpoint handling are not.
- **Production resilience and observability:** no DLQ/backpressure workflow,
  HPA/canary policy, distributed tracing, or provisioned Grafana dashboard is
  implemented. Redpanda public metrics and Spark master/worker metrics are
  scraped, but Spark job/executor metrics require a running job. The API
  currently exposes basic request count and duration metrics.

These are future acceptance checks. Add executable tests and repeatable
screenshots when each pipeline feature is implemented.

## Troubleshooting commands

Use these when a check fails; inspect logs before restarting or deleting
resources:

```powershell
kubectl -n $Namespace describe pod <pod-name>
kubectl -n $Namespace logs <pod-name> --all-containers
kubectl -n $Namespace get events --sort-by=.lastTimestamp
kubectl -n $Namespace get pods,pvc,services
```
