# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify the reference collector against real Pod stdout and Loki's query API."""

import json
import os
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from e2e_harness.kubernetes import JOB_ID_LABEL, OwnedCluster, container_log_output, created_pod, ready_pod, rfc3339_ns
from e2e_harness.recovery_client import LogsApi
from recovery_libs.testing.scenario import Evidence

NAMESPACE = os.environ.get("LAUNCHER_KUBERNETES_JOBSET_NAMESPACE", "recovery-dev")
IMAGE = os.environ.get("KUBERNETES_SMOKE_IMAGE", "busybox:1.37.0")


def worker_command(line: str) -> list[str]:
    """Emit one line and stay alive while the collector discovers the Pod."""
    return ["sh", "-c", 'echo "$1"; sleep 300', "log-smoke", line]


def runtime_line(output: str, line: str) -> tuple[int, str] | None:
    """The source time and body of a container log that is exactly one timestamped `line` and its newline."""
    timestamp, _, body = output.partition(" ")
    return (rfc3339_ns(timestamp), body) if body == line + "\n" else None


def in_loki(logs: LogsApi, *, job_id: str, marker: str, source_ns: int, body: str, pod: dict[str, Any]) -> Evidence:
    """Loki holds the runtime's exact body at its exact source time, only under the Pod's own identity.

    The query covers the source time's whole second, from the runtime clock alone: Loki returns entries at or after
    `start` and before `end`. The raw response is compared because `decode_log_response` keeps only microseconds of
    a Loki timestamp.
    """
    second = datetime.fromtimestamp(source_ns // 10**9, UTC)
    response = logs.query(
        labels={"appName": "kubernetes-app-log", "job_id": job_id},
        contains=marker,
        start=second.strftime("%Y-%m-%dT%H:%M:%SZ"),
        end=(second + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    ).json()
    identities = [
        {key: stream["stream"].get(key) for key in ("pod_uid", "container", "node_name")}
        for stream in response["data"]["result"]
        for entry in stream["values"]
        if entry[:2] == [str(source_ns), body]
    ]
    expected = {"pod_uid": pod["metadata"]["uid"], "container": "worker", "node_name": pod["spec"]["nodeName"]}
    return Evidence(
        bool(identities) and all(identity == expected for identity in identities),
        f"Loki entries at {source_ns} ns with the runtime body: {identities}; expected {expected}",
    )


def test_enrolled_pod_stdout_reaches_loki(owned_cluster: OwnedCluster, collected_logs: LogsApi) -> None:
    """Collect a labeled Pod's stdout without accepting identity from the body.

    The launcher cannot label a bare Pod, so this test creates one through the harness.
    """
    job_id = str(uuid4())
    pod_name = f"log-smoke-{job_id}"
    marker = f"collector-smoke-{job_id}"
    line = json.dumps({"msg": marker, "job_id": "spoofed", "pod_uid": "spoofed", "appName": "slurm-app-log"})
    pod = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": pod_name, "labels": {JOB_ID_LABEL: job_id}},
        "spec": {
            "restartPolicy": "Never",
            "containers": [{"name": "worker", "image": IMAGE, "command": worker_command(line)}],
        },
    }
    with created_pod(owned_cluster, pod, namespace=NAMESPACE):
        observed = ready_pod(owned_cluster, namespace=NAMESPACE, name=pod_name)
        assert observed["metadata"]["labels"][JOB_ID_LABEL] == job_id
        output = container_log_output(owned_cluster, namespace=NAMESPACE, pod=pod_name, container="worker")
        runtime = runtime_line(output, line)
        assert runtime, f"runtime log is not exactly one line {line!r}: {output!r}"
        source_ns, body = runtime
        deadline = time.monotonic() + 60
        while True:
            evidence = in_loki(
                collected_logs, job_id=job_id, marker=marker, source_ns=source_ns, body=body, pod=observed
            )
            if evidence.observed:
                return
            if time.monotonic() >= deadline:
                raise AssertionError(evidence.summary)
            time.sleep(1)
