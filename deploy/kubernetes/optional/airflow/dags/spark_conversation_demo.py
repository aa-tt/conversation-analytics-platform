from __future__ import annotations

import json
import os
import ssl
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.operators.python import PythonOperator


NAMESPACE_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
TOKEN_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/token"
CA_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
SPARK_IMAGE = "apache/spark:3.5.3"
JOB_TIMEOUT_SECONDS = 900


def _kubernetes_request(
    method: str,
    path: str,
    token: str,
    ssl_context: ssl.SSLContext,
    body: dict[str, object] | None = None,
) -> dict[str, object] | str:
    host = os.environ["KUBERNETES_SERVICE_HOST"]
    port = os.environ.get(
        "KUBERNETES_SERVICE_PORT_HTTPS",
        os.environ.get("KUBERNETES_SERVICE_PORT", "443"),
    )
    request_body = None if body is None else json.dumps(body).encode("utf-8")
    request = Request(
        f"https://{host}:{port}{path}",
        data=request_body,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
    )
    try:
        with urlopen(request, context=ssl_context, timeout=30) as response:
            response_text = response.read().decode("utf-8")
            content_type = response.headers.get("Content-Type", "")
    except HTTPError as error:
        details = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Kubernetes API returned HTTP {error.code} for {method} {path}: "
            f"{details}"
        ) from error
    except URLError as error:
        raise RuntimeError(
            f"Could not reach the Kubernetes API for {method} {path}: {error}"
        ) from error
    if "application/json" in content_type:
        parsed_response = json.loads(response_text)
        if isinstance(parsed_response, dict):
            return parsed_response
        raise RuntimeError(f"Kubernetes returned unexpected JSON for {method} {path}.")
    return response_text


def _get_driver_logs(
    namespace: str,
    job_name: str,
    token: str,
    ssl_context: ssl.SSLContext,
) -> str:
    selector = urlencode({"labelSelector": f"job-name={job_name}"})
    pods_response = _kubernetes_request(
        "GET",
        f"/api/v1/namespaces/{namespace}/pods?{selector}",
        token,
        ssl_context,
    )
    if not isinstance(pods_response, dict):
        raise RuntimeError("Kubernetes returned an invalid pod-list response.")
    items = pods_response.get("items")
    if not isinstance(items, list) or not items or not isinstance(items[0], dict):
        return "Spark submit pod has not been created yet."
    metadata = items[0].get("metadata")
    if not isinstance(metadata, dict):
        raise RuntimeError("Spark submit pod response did not contain metadata.")
    pod_name = metadata.get("name")
    if not isinstance(pod_name, str):
        raise RuntimeError("Spark submit pod response did not contain a pod name.")
    logs = _kubernetes_request(
        "GET",
        f"/api/v1/namespaces/{namespace}/pods/{pod_name}/log",
        token,
        ssl_context,
    )
    if not isinstance(logs, str):
        raise RuntimeError("Kubernetes returned an unexpected response for pod logs.")
    return logs


def submit_spark_demo() -> str:
    with open(NAMESPACE_FILE, encoding="utf-8") as namespace_file:
        namespace = namespace_file.read().strip()
    with open(TOKEN_FILE, encoding="utf-8") as token_file:
        token = token_file.read().strip()
    ssl_context = ssl.create_default_context(cafile=CA_FILE)
    job_name = f"spark-conversation-demo-{uuid.uuid4().hex[:10]}"
    jobs_path = f"/apis/batch/v1/namespaces/{namespace}/jobs"

    job: dict[str, object] = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": job_name,
            "labels": {"app.kubernetes.io/name": "spark-conversation-demo"},
        },
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": JOB_TIMEOUT_SECONDS,
            "ttlSecondsAfterFinished": 3600,
            "template": {
                "metadata": {
                    "labels": {"app.kubernetes.io/name": "spark-conversation-demo"}
                },
                "spec": {
                    "restartPolicy": "Never",
                    "automountServiceAccountToken": False,
                    "containers": [
                        {
                            "name": "spark-submit",
                            "image": SPARK_IMAGE,
                            "command": ["/bin/bash", "-lc"],
                            "args": [
                                "/opt/spark/bin/spark-submit "
                                "--master spark://spark-master:7077 "
                                "--deploy-mode client "
                                "--driver-memory 512m "
                                "--packages "
                                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 "
                                "--conf spark.jars.ivy=/tmp/.ivy2 "
                                "--conf spark.driver.host=${POD_IP} "
                                "--conf spark.driver.bindAddress=0.0.0.0 "
                                "--conf spark.executor.memory=512m "
                                "--conf spark.executor.cores=1 "
                                "/opt/spark-jobs/spark_demo.py"
                            ],
                            "env": [
                                {
                                    "name": "POD_IP",
                                    "valueFrom": {
                                        "fieldRef": {"fieldPath": "status.podIP"}
                                    },
                                }
                            ],
                            "resources": {
                                "requests": {"cpu": "100m", "memory": "512Mi"},
                                "limits": {"cpu": "1", "memory": "1536Mi"},
                            },
                            "volumeMounts": [
                                {
                                    "name": "spark-job",
                                    "mountPath": "/opt/spark-jobs",
                                    "readOnly": True,
                                }
                            ],
                        }
                    ],
                    "volumes": [
                        {
                            "name": "spark-job",
                            "configMap": {"name": "spark-demo-job"},
                        }
                    ],
                },
            },
        },
    }

    _kubernetes_request("POST", jobs_path, token, ssl_context, job)
    job_path = f"{jobs_path}/{job_name}"
    deadline = time.monotonic() + JOB_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        status_response = _kubernetes_request(
            "GET",
            job_path,
            token,
            ssl_context,
        )
        if not isinstance(status_response, dict):
            raise RuntimeError("Kubernetes returned an invalid Spark Job response.")
        status = status_response.get("status")
        if not isinstance(status, dict):
            status = {}
        succeeded = status.get("succeeded", 0)
        failed = status.get("failed", 0)
        if isinstance(succeeded, int) and succeeded > 0:
            logs = _get_driver_logs(namespace, job_name, token, ssl_context)
            print(logs)
            return f"Spark demo completed successfully as Kubernetes Job {job_name}."
        if isinstance(failed, int) and failed > 0:
            logs = _get_driver_logs(namespace, job_name, token, ssl_context)
            raise RuntimeError(f"Spark demo Job {job_name} failed:\n{logs}")
        time.sleep(5)

    logs = _get_driver_logs(namespace, job_name, token, ssl_context)
    raise TimeoutError(
        f"Spark demo Job {job_name} did not finish within "
        f"{JOB_TIMEOUT_SECONDS} seconds:\n{logs}"
    )


with DAG(
    dag_id="spark_conversation_demo",
    description="Aggregate the current conversation-events Kafka topic with Spark.",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={"execution_timeout": timedelta(minutes=20)},
    tags=["spark", "conversation-analytics", "demo"],
) as dag:
    PythonOperator(
        task_id="submit_spark_demo",
        python_callable=submit_spark_demo,
    )
