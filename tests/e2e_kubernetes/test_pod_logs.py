# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify the reference collector against real Pod stdout and Loki's query API."""

import json
import os
import subprocess
import time
from datetime import datetime
from urllib.parse import urlencode
from uuid import UUID, uuid4

import pytest
from e2e_harness.kubernetes import JOB_ID_LABEL, OwnedCluster


@pytest.fixture
def kubectl(owned_cluster: OwnedCluster) -> list[str]:
    """Scope commands to the test wrapper's verified owned Kind cluster and workload namespace."""
    return owned_cluster.argv(namespace=os.environ.get("LAUNCHER_KUBERNETES_JOBSET_NAMESPACE", "recovery-dev"))


def worker(line: str) -> dict:
    """Emit one line and stay alive while the collector discovers the Pod."""
    return {
        "restartPolicy": "Never",
        "containers": [
            {
                "name": "worker",
                "image": os.environ.get("KUBERNETES_SMOKE_IMAGE", "busybox:1.37.0"),
                "command": ["sh", "-c", 'echo "$1"; sleep 300', "log-smoke", line],
            }
        ],
    }


def test_enrolled_pod_stdout_reaches_loki(kubectl: list[str]) -> None:
    """Collect a labeled Pod's stdout without accepting identity from the body."""
    job_id = str(uuid4())
    pod_name = f"log-smoke-{job_id}"
    marker = f"collector-smoke-{job_id}"
    line = json.dumps({"msg": marker, "job_id": "spoofed", "pod_uid": "spoofed", "appName": "slurm-app-log"})
    pod = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": pod_name, "labels": {JOB_ID_LABEL: job_id}},
        "spec": worker(line),
    }
    subprocess.run([*kubectl, "create", "-f", "-"], input=json.dumps(pod), text=True, check=True)
    try:
        assert_pod_log(kubectl, pod_name, job_id, marker, line)
    finally:
        subprocess.run([*kubectl, "delete", "pod", pod_name, "--ignore-not-found", "--wait=false"], check=True)


@pytest.mark.recovery_stack
def test_jobset_enrollment_reaches_loki(kubectl: list[str]) -> None:
    """Follow the UUID from workload CREATE admission through the Pod and Loki."""
    name = f"admission-log-{uuid4().hex[:12]}"
    marker = f"enrollment-smoke-{uuid4()}"
    jobset = {
        "apiVersion": "jobset.x-k8s.io/v1alpha2",
        "kind": "JobSet",
        "metadata": {"name": name, "labels": {"recovery.nvidia.com/enabled": "true"}},
        "spec": {
            "replicatedJobs": [
                {"name": "workers", "replicas": 1, "template": {"spec": {"template": {"spec": worker(marker)}}}}
            ]
        },
    }
    admitted = json.loads(
        subprocess.check_output([*kubectl, "create", "-f", "-", "-o", "json"], input=json.dumps(jobset), text=True)
    )
    try:
        job_id = admitted["metadata"].get("labels", {}).get(JOB_ID_LABEL)
        assert job_id, "enrollment did not stamp the JobSet job ID"
        assert str(UUID(job_id)) == job_id
        template = admitted["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
        assert template["metadata"]["labels"][JOB_ID_LABEL] == job_id
        selector = f"jobset.sigs.k8s.io/jobset-name={name}"
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            pods = json.loads(subprocess.check_output([*kubectl, "get", "pods", "-l", selector, "-o", "json"]))
            if pods["items"]:
                assert len(pods["items"]) == 1
                assert_pod_log(kubectl, pods["items"][0]["metadata"]["name"], job_id, marker, marker)
                return
            time.sleep(1)
        pytest.fail(f"JobSet {name} did not create a worker Pod")
    finally:
        subprocess.run([*kubectl, "delete", "jobset", name, "--ignore-not-found", "--wait=false"], check=True)


def assert_pod_log(kubectl: list[str], pod_name: str, job_id: str, marker: str, line: str) -> None:
    """Compare the runtime log record and Pod identity with the Loki result."""
    subprocess.run(
        [*kubectl, "wait", "--for=condition=Ready", f"pod/{pod_name}", "--timeout=120s"],
        check=True,
    )
    observed = json.loads(subprocess.check_output([*kubectl, "get", "pod", pod_name, "-o", "json"]))
    assert observed["metadata"]["labels"][JOB_ID_LABEL] == job_id
    log = subprocess.check_output([*kubectl, "logs", "--timestamps", pod_name], text=True)
    timestamp, body = log.split(" ", 1)
    assert body == line + "\n"
    seconds, _, fraction = timestamp.rstrip("Z").partition(".")
    source_ns = int(datetime.fromisoformat(seconds + "+00:00").timestamp()) * 10**9
    source_ns += int(fraction.ljust(9, "0"))
    query = urlencode(
        {
            "query": f'{{appName="kubernetes-app-log",job_id="{job_id}"}} |= "{marker}"',
            "start": source_ns,
        }
    )
    endpoint = "/api/v1/namespaces/recovery-dev/services/loki-gateway:http/proxy/loki/api/v1/query_range"
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = json.loads(subprocess.check_output([*kubectl, "get", "--raw", f"{endpoint}?{query}"]))
        for stream in result["data"]["result"]:
            if any(entry[:2] == [str(source_ns), body] for entry in stream["values"]):
                assert stream["stream"]["pod_uid"] == observed["metadata"]["uid"]
                assert stream["stream"]["container"] == "worker"
                assert stream["stream"]["node_name"] == observed["spec"]["nodeName"]
                return
        time.sleep(1)
    raise AssertionError(f"Loki did not return {marker!r} with source timestamp {timestamp}")
