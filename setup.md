# Local Setup Guide (Windows)

This guide takes the project from a fresh Windows machine to its first local
Kubernetes deployment, then outlines how to run the analytics pipeline as it
is implemented. The current application path is an ingestion API and Redpanda
broker, with an optional manually triggered Airflow DAG that submits a bounded
Kafka-to-Spark batch. Durable analytics storage and downstream query stages
remain roadmap items.

## 1. Check Windows and virtualization

Rancher Desktop's current Windows requirements include Windows 11 (Home is
supported), virtualization support, and WSL. Check **Settings > System > About**
for your Windows version. Check **Task Manager > Performance > CPU** and make
sure **Virtualization** is enabled. If it is disabled, enable hardware
virtualization in the computer's firmware/BIOS; contact your administrator if
this is a managed computer.

Rancher Desktop's [Windows installation requirements](https://docs.rancherdesktop.io/getting-started/installation/#windows)
recommend at least 8 GB RAM and 4 CPUs. This machine has 16 GB RAM and about
109 GB free disk. The single deployment command in this guide starts all
currently manifested services; allocate up to 8 GB to Rancher Desktop and
monitor Windows memory and disk usage.

## 2. Install WSL 2

Open **PowerShell as Administrator** and run:

```powershell
wsl --install
```

Restart Windows when prompted. On the first Ubuntu launch, create a Linux
username and password. The Linux password is used for `sudo`; it does not
display while you type.

Open a regular PowerShell window and verify WSL is installed and using
version 2:

```powershell
wsl --status
wsl --list --verbose
```

The Ubuntu distribution should show version `2`. If an existing distribution
shows version `1`, convert it with:

```powershell
wsl --set-version Ubuntu 2
```

If WSL is already installed, update it instead of reinstalling:

```powershell
wsl --update
```

WSL is a Rancher Desktop prerequisite on Windows. You do not need to install
Kubernetes inside Ubuntu; Rancher Desktop manages the local Kubernetes
cluster. Running the project commands in PowerShell, as shown below, is the
simplest initial setup.

More detail: [Microsoft's WSL installation guide](https://learn.microsoft.com/en-us/windows/wsl/install).

## 3. Install Rancher Desktop and start Kubernetes

1. Download the current Windows `.msi` installer from the
   [Rancher Desktop releases page](https://github.com/rancher-sandbox/rancher-desktop/releases).
2. Run the installer and follow its prompts. An administrator may need to
   approve installation of the privileged service.
3. Launch Rancher Desktop from the Start menu.
4. Choose **Containerd** as the container engine. This guide builds the API
   image with Rancher Desktop's `nerdctl`.
5. Enable Kubernetes and allow Rancher Desktop to download its Kubernetes
   images. The first startup can take several minutes.
6. In Rancher Desktop's **Preferences > Kubernetes** (wording can vary by
   release), select a stable Kubernetes version and apply/restart if asked.
7. For a WSL 2-backed installation, set global WSL limits in
   `%UserProfile%\.wslconfig`. A reasonable starting point on this 16 GB
   machine is:

   ```ini
   [wsl2]
   memory=8GB
   processors=4
   ```

   Apply changes from PowerShell with `wsl --shutdown`; this stops all WSL
   distributions, including Rancher Desktop, so start Rancher Desktop again
   afterward. Leave enough memory for Windows; the complete service stack and
   Spark jobs can be demanding together. Leave disk allocation sufficient for
   the 5 GiB broker volume, Kubernetes images, and application images.
8. Wait until Rancher Desktop reports Kubernetes as running.

Rancher Desktop installs supporting tools including `kubectl` and `nerdctl`.
Close and reopen PowerShell after installation, then check:

```powershell
kubectl version --client
kubectl config current-context
kubectl get nodes
nerdctl --version
```

The context should be `rancher-desktop`, and the node should become `Ready`.
If another Kubernetes context is active, switch explicitly:

```powershell
kubectl config use-context rancher-desktop
kubectl get nodes
```

Optional: to run Kubernetes commands from Ubuntu, open Rancher Desktop's WSL
integration preferences and enable integration for that distribution. See
[Rancher Desktop WSL integration](https://docs.rancherdesktop.io/ui/preferences/wsl/integrations/).
From Ubuntu, use `kubectl.exe`; it reads the Windows Rancher kubeconfig. If
the command is not on the imported `PATH`, restart VS Code/your terminal or
invoke it directly:

```bash
"/mnt/c/Program Files/Rancher Desktop/resources/resources/win32/bin/kubectl.exe" get nodes
```

The remaining commands in this guide are written for PowerShell.

## 4. Install Python and prepare the project

Install Python 3.12 for Windows from
[python.org](https://www.python.org/downloads/windows/) or with WinGet:

```powershell
winget install --id Python.Python.3.12 --exact --scope user
```

If using the installer, make sure its option to add Python to `PATH` is
enabled. Open a new PowerShell window and verify:

```powershell
python --version
python -m pip --version
```

From the project root, create a virtual environment and install the project
and test dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev,analytics]"
python -m pytest
```

The `analytics` extra installs DuckDB and PyArrow. The Spark Kubernetes image
already includes PySpark, so it does not need to be installed in this virtual
environment to use the cluster. If you want to run PySpark locally instead,
install Java 17 and the optional `processing` extra; use Python 3.12 for the
project's Spark 3.5.3 version:

```powershell
winget install --id EclipseAdoptium.Temurin.17.JDK --exact --scope user
java -version
python -m pip install -e ".[processing]"
```

The optional analytics and processing dependencies are not needed to run the
FastAPI ingestion service by itself; use `python -m pip install -e ".[dev]"`
for that smaller environment.

If PowerShell blocks activation, allow scripts for only the current terminal
session, then activate again:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

This does not change the machine-wide execution policy. You can also skip
activation and run `.\.venv\Scripts\python.exe -m pip ...` and
`.\.venv\Scripts\python.exe -m pytest`.

## 5. Build and deploy the complete local stack

Make sure Rancher Desktop is running and `kubectl config current-context`
returns `rancher-desktop`. The root Kustomize configuration includes the core
API and Redpanda resources plus every currently manifested service under
`deploy/kubernetes/optional/`. Create the namespace and its local-only Secrets
once before the first deployment; do not commit or share the generated
credentials:

```powershell
$Namespace = "conversation-analytics"
if (-not (kubectl get namespace $Namespace --ignore-not-found -o name)) {
    kubectl create namespace $Namespace
}

$seaweedfsSecret = [guid]::NewGuid().ToString("N")
kubectl -n $Namespace create secret generic seaweedfs-s3-credentials `
    --from-literal=access-key=localadmin `
    --from-literal="secret-key=$seaweedfsSecret"

$postgresPassword = [guid]::NewGuid().ToString("N")
kubectl -n $Namespace create secret generic postgres-credentials `
    --from-literal=username=conversation_analytics `
    --from-literal="password=$postgresPassword"

$grafanaPassword = [guid]::NewGuid().ToString("N")
kubectl -n $Namespace create secret generic grafana-credentials `
    --from-literal=admin-user=localadmin `
    --from-literal="admin-password=$grafanaPassword"
Write-Host "Grafana username: localadmin"
Write-Host "Grafana password: $grafanaPassword"
```

On later deployments, keep the existing Secrets and skip the `create secret`
commands. Build the API image, then deploy the **entire stack with this single
apply command**:

```powershell
nerdctl --namespace k8s.io build -t conversation-analytics-api:dev .
kubectl apply -k deploy/kubernetes
```

Wait for the main services to become ready:

```powershell
kubectl -n $Namespace get pods -o wide
kubectl -n $Namespace rollout status statefulset/redpanda --timeout=300s
kubectl -n $Namespace rollout status deployment/conversation-analytics-api --timeout=180s
kubectl -n $Namespace rollout status statefulset/airflow --timeout=600s
```

If a workload does not become ready, inspect pod events and logs before
reapplying:

```powershell
kubectl -n $Namespace get pods -o wide
kubectl -n $Namespace describe pods
kubectl -n $Namespace get events --sort-by=.lastTimestamp
```

Port-forward the API when you need to use it. Keep this PowerShell window open:

```powershell
kubectl -n conversation-analytics port-forward service/conversation-analytics-api 8000:8000
```

In another PowerShell window, check health and open the interactive API docs:

```powershell
Invoke-RestMethod http://localhost:8000/health/live
Invoke-RestMethod http://localhost:8000/health/ready
Start-Process http://localhost:8000/docs
```

Submit a sample conversation event:

```powershell
$event = @{
    event_id = "event-0001"
    conversation_id = "conversation-123"
    customer_id = "customer-456"
    message = "I need help with my bill"
    timestamp = "2026-12-07T10:00:00Z"
} | ConvertTo-Json

Invoke-RestMethod `
    -Method Post `
    -Uri http://localhost:8000/conversation/event `
    -ContentType "application/json" `
    -Body $event
```

The API responds with `202 Accepted` after Redpanda acknowledges the event.
An invalid event returns `422`; a broker publishing failure returns `503`.
Prometheus-format API metrics are available at
`http://localhost:8000/metrics`. Redpanda Console and Prometheus/Grafana are
also deployed by the same root apply command; see the access instructions
below.

## 6. Access the deployed services

All components described below are included in
`kubectl apply -k deploy/kubernetes`; do not apply the base and optional
Kustomizations separately. The optional directory is retained to organize
service manifests, but the root Kustomization deploys those resources together.

### Redpanda Console (topics and broker status)

The base Redpanda service exposes its Kafka API on port `9092` and its Admin
API on port `9644` inside the cluster. Redpanda Console uses both APIs to show
topics, messages, consumer groups, and broker information.

```powershell
kubectl -n conversation-analytics rollout status deployment/redpanda-console --timeout=180s
kubectl -n conversation-analytics port-forward service/redpanda-console 8082:8080
```

Open `http://localhost:8082`. This local Console has no authentication and is
reachable only through the port-forward; do not expose it publicly.

### SeaweedFS (S3-compatible object storage)

The MinIO image registry returned `401 Unauthorized` in this environment, so
the stack uses SeaweedFS 4.56. The root Kustomize deployment starts its
single-node master, volume server, filer, and S3 gateway. Its Secret was created
in the initial setup section.

```powershell
kubectl -n conversation-analytics rollout status statefulset/seaweedfs --timeout=180s
```

SeaweedFS stores data in a 10 GiB persistent volume. The in-cluster S3 API is
`http://seaweedfs:8333`; its master UI can be opened locally with:

```powershell
kubectl -n conversation-analytics port-forward service/seaweedfs 8333:8333 9333:9333
Start-Process http://localhost:9333
```

For a local S3 client, the access key is `localadmin`. Load the generated
secret into the current PowerShell session without printing it:

```powershell
$env:AWS_ACCESS_KEY_ID = "localadmin"
$encodedSecret = kubectl -n conversation-analytics get secret seaweedfs-s3-credentials -o 'jsonpath={.data.secret-key}'
$env:AWS_SECRET_ACCESS_KEY = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encodedSecret))
```

These environment variables apply only to the current PowerShell window; do
not commit or share the secret.

To remove the component, its S3 credentials, and its local object data:

```powershell
kubectl delete -k deploy/kubernetes/optional/seaweedfs
kubectl -n conversation-analytics delete pvc data-seaweedfs-0
kubectl -n conversation-analytics delete secret seaweedfs-s3-credentials
```

Deleting the PVC permanently deletes local object data.

### PostgreSQL

The root Kustomize deployment starts the single-node PostgreSQL StatefulSet.
Its local-only credential Secret was created in the initial setup section.

```powershell
kubectl -n conversation-analytics rollout status statefulset/postgres --timeout=180s
```

The in-cluster address is `postgres:5432`, database
`conversation_analytics`. Data is stored in a 5 GiB persistent volume claim.
Delete the claim only when you intend to permanently remove local database
data:

```powershell
kubectl delete -k deploy/kubernetes/optional/postgres
kubectl -n conversation-analytics delete pvc data-postgres-0
kubectl -n conversation-analytics delete secret postgres-credentials
```

### Redis

The root Kustomize deployment starts the single-node Redis StatefulSet:

```powershell
kubectl -n conversation-analytics rollout status statefulset/redis --timeout=180s
```

Redis is available inside Kubernetes at `redis:6379`; its AOF data is stored
in a 1 GiB persistent volume claim. This local development instance has no
authentication and must not be exposed outside the cluster. Delete the PVC
only when its data can be discarded:

```powershell
kubectl delete -k deploy/kubernetes/optional/redis
kubectl -n conversation-analytics delete pvc data-redis-0
```

### Spark (standalone development cluster)

The root Kustomize deployment starts the Spark master and one worker:

```powershell
kubectl -n conversation-analytics rollout status deployment/spark-master --timeout=180s
kubectl -n conversation-analytics rollout status deployment/spark-worker --timeout=180s
```

The Spark image contains PySpark. The master is reachable inside Kubernetes at
`spark://spark-master:7077`; the master web UI can be opened locally with:

```powershell
kubectl -n conversation-analytics port-forward service/spark-master 18080:8080
Start-Process http://localhost:18080
```

This is a small standalone development cluster, not a production Spark
deployment. The Airflow demo DAG submits a bounded PySpark batch that reads
the current records from Redpanda's `conversation-events` topic and aggregates
them by customer. The matching Spark 3.5.3 / Scala 2.12 Kafka connector is
downloaded from Maven when the job starts, so cluster egress to Maven Central
is required. Each DAG run reads from the earliest available offset through the
latest offset at job start; this demo prints results but does not commit Kafka
offsets or persist them to Parquet. DuckDB is a Python library and Parquet is a
storage format; neither has a standalone Kubernetes Deployment.

The optional Spark component enables its Prometheus servlet for the master
and worker. Prometheus scrapes those endpoints; job/executor metrics will be
available only while Spark jobs are running.

### Airflow (single-node development instance)

The root Kustomize deployment starts the Airflow StatefulSet:

```powershell
kubectl -n conversation-analytics rollout status statefulset/airflow --timeout=600s
```

This local-only `airflow standalone` instance uses SQLite and persists its
home directory in a 2 GiB PVC. It is not a production configuration. The
`spark_conversation_demo` DAG submits a bounded Kubernetes Job that reads
`conversation-events` from Redpanda and runs a small customer-level
aggregation on the Spark standalone cluster. It requires at least one event
in the topic and network access to Maven Central when the connector is first
resolved in each ephemeral job pod. This demo prints its results; it does not
commit offsets or persist analytics data. The Airflow service account has
namespace-scoped permissions to create and inspect only the Job and its
pod/logs.

The DAG file is projected as a single file with `subPath`. This avoids Airflow
recursively traversing Kubernetes' ConfigMap `..data` symlink when scanning
the DAG directory. Confirm the pod becomes ready and that Airflow discovers
the DAG:

```powershell
kubectl -n conversation-analytics exec airflow-0 -c airflow -- airflow dags list
```

Forward its web UI and inspect startup logs for the generated local admin
credentials. Airflow startup logs may contain credentials; do not share them:

```powershell
kubectl -n conversation-analytics logs statefulset/airflow
kubectl -n conversation-analytics port-forward service/airflow 18082:8080
Start-Process http://localhost:18082
```

In the Airflow UI, unpause `spark_conversation_demo` if needed and trigger it.
The task waits for Spark to finish and includes the Spark submit pod logs in
its task log. View the Spark master UI at `http://localhost:18080`; while the
job runs it appears as an active application, then in the completed
applications list. Completed Kubernetes Jobs are retained for one hour.

If the pod is `Running` but not `Ready`, or service port-forwarding reports
connection refused, first allow the startup probe time to complete. A `0/1`
snapshot taken only 10 seconds after recreating the pod is not enough to
diagnose a failure. If it remains unready, check the pod, service endpoints,
and container logs before restarting it:

```powershell
kubectl -n conversation-analytics get pod airflow-0
kubectl -n conversation-analytics get endpoints airflow
kubectl -n conversation-analytics describe pod airflow-0
kubectl -n conversation-analytics logs airflow-0 -c airflow --tail=200
```

If the pod has restarted, inspect its previous container logs as well:

```powershell
kubectl -n conversation-analytics logs airflow-0 -c airflow --previous --tail=200
```

The Service has no endpoints until the pod passes its `/health` readiness
probe. A port-forward to the Service can therefore fail while the pod is
unready; forwarding directly to `pod/airflow-0` also requires a webserver
listening on port 8080. Use the logs and pod events to diagnose a continued
failure rather than repeatedly deleting the pod. The 2 GiB PVC preserves
Airflow's local database across pod recreation.

### Prometheus and Grafana

The Grafana credential Secret is created in the initial setup section.
Prometheus scrapes the API `/metrics`, Redpanda `/public_metrics`, and Spark
master/worker metrics endpoints every 15 seconds. Grafana is provisioned with
Prometheus as its default data source, so these metrics are available in
Explore.

```powershell
kubectl -n conversation-analytics rollout status deployment/prometheus --timeout=180s
kubectl -n conversation-analytics rollout status deployment/grafana --timeout=180s
```

For an existing deployment, restart Grafana after changing its dashboard or
data-source ConfigMaps so it reloads the provisioned files:

```powershell
kubectl -n conversation-analytics rollout restart deployment/grafana
kubectl -n conversation-analytics rollout status deployment/grafana --timeout=180s
```

Open each UI in its own PowerShell window:

```powershell
kubectl -n conversation-analytics port-forward service/prometheus 19090:9090
Start-Process http://localhost:19090
```

```powershell
kubectl -n conversation-analytics port-forward service/grafana 13000:3000
Start-Process http://localhost:13000
```

Grafana automatically provisions a **Platform / Redpanda and Spark** dashboard
with broker, partition, produced-record, API request-rate, and Spark
master/worker health panels. Use Grafana Explore for additional metrics. If
Prometheus is already running after its configuration changes, reload it
through its lifecycle endpoint while the Prometheus port-forward is active:

```powershell
Invoke-WebRequest -Method Post http://localhost:19090/-/reload -UseBasicParsing
```

Prometheus stores metrics in ephemeral pod storage, so its time series are
discarded if the pod is replaced. Remove monitoring and its local credentials
with:

```powershell
kubectl delete -k deploy/kubernetes/optional/observability
kubectl -n conversation-analytics delete secret grafana-credentials
```

### Check the complete stack

```powershell
kubectl -n conversation-analytics get pods
```

The single root apply command starts every currently manifested service and
can consume substantial RAM. There is no application integration or pipeline
job for several of these services yet. Iceberg is a table format/catalog
integration, not an interchangeable stand-alone service; add a catalog when
the Iceberg data path is implemented.

### Inspect or stop the deployment

In Rancher Desktop, inspect the `conversation-analytics` namespace, its
Deployment and StatefulSet, and pod logs. From PowerShell:

```powershell
kubectl -n conversation-analytics get all
kubectl -n conversation-analytics get pvc
```

Stop the project workloads with one PowerShell command line while preserving
Kubernetes resources, Secrets, and persistent volume claims:

```powershell
kubectl -n conversation-analytics scale deployments,statefulsets --all --replicas=0; kubectl -n conversation-analytics delete jobs --all
```

This scales Deployments and StatefulSets to zero and deletes any batch Jobs
(including an active Spark demo Job). Pods may take a short time to terminate.
Port-forwards will close as their pods stop. Persistent data in PVCs is kept.
To start the stack again, reapply the same root Kustomization:

```powershell
kubectl apply -k deploy/kubernetes
```

To remove the entire demo and its local data, including persistent volume
claims, delete the namespace instead. This is destructive:

```powershell
kubectl delete namespace conversation-analytics
```

## 7. Pipeline roadmap: how to run it as it is built

The API accepts events into Redpanda. The manually triggered Airflow/Spark
demo reads the topic as a bounded batch and prints a customer-level
aggregation, but it does not persist results or commit offsets. The remaining
pipeline work is to make that processing durable and production-oriented:

1. **Raw storage and replay:** extend the Spark consumer to persist validated
   raw events as partitioned Parquet in a Bronze data area, with explicit
   checkpoint/offset handling and replay/duplicate tests.
2. **Analytics and query API:** use DuckDB to query Bronze Parquet and produce
   Silver/Gold metrics. Add API endpoints only when backed by stored results.
3. **Object storage and table format:** use the optional SeaweedFS service for
   shared S3-compatible storage, then introduce Iceberg when table evolution,
   snapshots, or multi-writer table behavior is implemented.
4. **Distributed processing and orchestration:** expand the current
   manually-triggered Airflow/Spark demo into scheduled and recoverable
   workflows with durable outputs and offset handling.
5. **Application state and operations:** connect the optional PostgreSQL and
   Redis services to implemented API features for durable query state, caching,
   or rate limits. Redpanda public metrics, Spark master/worker metrics, and
   API metrics are already scraped; add further panels as pipeline features
   and metrics are implemented.

For each new pipeline stage, add the consuming code and tests, configure its
Kubernetes resources, and document its inputs, outputs, health checks, logs,
and cleanup commands here.

## Resource and data notes

- The initial Redpanda StatefulSet requests a **5 GiB persistent volume** and
  has a **1.5 GiB memory limit**. The API has a 512 MiB memory limit.
- Optional SeaweedFS requests a **10 GiB**, PostgreSQL a **5 GiB**, Redis a
  **1 GiB**, and Airflow a **2 GiB persistent volume**. Spark, Prometheus,
  Grafana, and Redpanda Console use bounded resources and ephemeral data by
  default. Avoid running every component together with a Spark workload on
  this 16 GB host.
- Kubernetes VM/image storage uses host disk. Monitor free space in Windows
  while pulling images and creating persistent volumes.
- The broker volume contains local demo data. Deleting the project namespace
  deletes that volume's claim.
- Keep secrets out of manifests and source control. The local demo currently
  has no authentication and is for development only.
