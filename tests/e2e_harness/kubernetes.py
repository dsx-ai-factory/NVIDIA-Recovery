# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Kubectl access to the owned Kind development cluster, verified the way deploy/tilt/kubernetes/dev.sh does."""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

JOB_ID_LABEL = "recovery.nvidia.com/job-id"
"""The label enrollment admission stamps on an opted-in workload and each of its Pod templates."""

REPOSITORY = Path(__file__).resolve().parents[2]

SCENARIO_OWNER_LABEL = "recovery.nvidia.com/scenario-owner"
"""The ownership label the JobSet launcher puts on what it creates; `created_pod` marks its Pods the same way."""

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_RFC3339 = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)?")


def rfc3339_ns(value: str) -> int:
    """Nanoseconds since the epoch of an RFC 3339 time with up to nanosecond precision; no zone means UTC.

    Container runtimes and Kubernetes report nanosecond times that `datetime` would truncate to microseconds,
    so the fraction is kept as digits.

    Raises:
        ValueError: If `value` is not such a time.
    """
    match = _RFC3339.fullmatch(value)
    if match is None:
        raise ValueError(f"not an RFC 3339 time: {value!r}")
    zone = match[3] or "Z"
    seconds = datetime.fromisoformat(match[1] + ("+00:00" if zone == "Z" else zone))
    return (seconds - _EPOCH) // timedelta(seconds=1) * 10**9 + int((match[2] or "").ljust(9, "0"))


class ClusterNotOwned(RuntimeError):
    """The selected cluster is not the profile's owned development cluster."""


@dataclass(frozen=True)
class OwnedCluster:
    """A Kind cluster whose identity matches the profile's ownership record.

    Every command pins the verified kubeconfig and context, so a different current context or an ambient
    KUBECONFIG can never redirect it.
    """

    kubeconfig: Path
    context: str

    def argv(self, *args: str, namespace: str | None = None) -> list[str]:
        """The full kubectl argument vector for `args`, pinned to this cluster."""
        scope = ("-n", namespace) if namespace else ()
        return [
            "kubectl",
            "--kubeconfig",
            str(self.kubeconfig),
            "--context",
            self.context,
            *scope,
            "--request-timeout=30s",
            *args,
        ]

    def kubectl(
        self, *args: str, namespace: str | None = None, stdin: str | None = None, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        """Run one bounded kubectl command against this cluster.

        Output is decoded as UTF-8 without newline translation, so a carriage return a workload writes into its
        log reaches the caller as written.

        Raises:
            RuntimeError: With `check`, if kubectl fails; the message carries kubectl's stderr.
        """
        argv = self.argv(*args, namespace=namespace)
        raw = subprocess.run(
            argv,
            input=None if stdin is None else stdin.encode(),
            capture_output=True,
            check=False,
            timeout=180,
        )
        result = subprocess.CompletedProcess(
            argv, raw.returncode, raw.stdout.decode(errors="replace"), raw.stderr.decode(errors="replace")
        )
        if check and result.returncode:
            raise RuntimeError(f"kubectl {args[0]} failed: {result.stderr.strip()}")
        return result


def owned_cluster_from_environment() -> OwnedCluster:
    """Verify and return the cluster that deploy/tilt/kubernetes/dev.sh selected for this run.

    Requires KUBECONFIG to be the profile's kubeconfig, its current context to be the cluster's `kind-` context
    (port-forwards select the current context), and the live kube-system namespace UID to equal the recorded
    ownership identity.

    Raises:
        ClusterNotOwned: If any of these does not hold.
    """
    cluster = os.environ.get("KUBERNETES_DEV_CLUSTER", "nvr-kubernetes-dev")
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", cluster):
        raise ClusterNotOwned("KUBERNETES_DEV_CLUSTER must be a lowercase DNS label")
    state = REPOSITORY / "deploy" / "tilt" / "tmp" / cluster
    kubeconfig = state / "kubeconfig"
    context = f"kind-{cluster}"
    if not os.environ.get("KUBECONFIG") or Path(os.environ["KUBECONFIG"]).resolve() != kubeconfig.resolve():
        raise ClusterNotOwned(f"KUBECONFIG must be {kubeconfig}; run through deploy/tilt/kubernetes/dev.sh test")
    if os.environ.get("LAUNCHER_KUBERNETES_JOBSET_CONTEXT") != context:
        raise ClusterNotOwned(f"LAUNCHER_KUBERNETES_JOBSET_CONTEXT must be {context}")
    owned_path = state / "owned"
    owned = owned_path.read_text().strip() if owned_path.is_file() else ""
    if not owned or not kubeconfig.is_file():
        raise ClusterNotOwned(f"no owned development cluster recorded in {state}")
    selected = OwnedCluster(kubeconfig=kubeconfig, context=context)
    current = subprocess.run(
        ["kubectl", "--kubeconfig", str(kubeconfig), "config", "current-context"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    if current != context:
        raise ClusterNotOwned(f"{kubeconfig} selects {current!r}, not {context}")
    uid = selected.kubectl("get", "namespace", "kube-system", "-o", "jsonpath={.metadata.uid}", check=False)
    if uid.returncode or uid.stdout.strip() != owned:
        raise ClusterNotOwned("cluster identity changed; refusing to use it")
    return selected


def container_log_output(cluster: OwnedCluster, *, namespace: str, pod: str, container: str) -> str:
    """A container's `kubectl logs --timestamps` output exactly as the runtime wrote it, line endings included."""
    return cluster.kubectl("logs", "--timestamps", pod, "-c", container, namespace=namespace).stdout


def await_container_log[T](
    cluster: OwnedCluster,
    accept: Callable[[str], T | None],
    *,
    namespace: str,
    pod: str,
    container: str,
    within: float = 30,
    interval: float = 1,
) -> T:
    """Re-read a container's log until `accept` returns a result, for at most `within` seconds.

    A container can be Ready before the runtime has recorded its first output, so one read can miss a line the
    container already wrote. `accept` receives the whole `container_log_output` each time, so a caller that requires
    exactly one line still rejects any extra output.

    Raises:
        AssertionError: If no read is accepted in time; the message carries the last output.
    """
    deadline = time.monotonic() + within
    while True:
        output = container_log_output(cluster, namespace=namespace, pod=pod, container=container)
        if (accepted := accept(output)) is not None:
            return accepted
        if time.monotonic() >= deadline:
            raise AssertionError(f"container {container} of Pod {pod} logged {output!r} after {within} seconds")
        time.sleep(interval)


def _delete_pod_incarnation(cluster: OwnedCluster, namespace: str, pod: dict[str, Any]) -> None:
    """Delete exactly this Pod, never a later Pod that reuses its name, as the JobSet launcher deletes JobSets.

    The API server applies the UID precondition atomically. If the delete fails, including when kubectl times out
    after the server may already have applied it, the Pod is re-read: when it is gone or another Pod now holds the
    name, this incarnation no longer exists and there is nothing to clean up. Otherwise the delete failure is raised,
    with any failure to re-read the Pod noted on it.
    """
    name, uid = pod["metadata"]["name"], pod["metadata"]["uid"]
    options = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": uid}}
    try:
        cluster.kubectl(
            "delete", "--raw", f"/api/v1/namespaces/{namespace}/pods/{name}", "-f", "-", stdin=json.dumps(options)
        )
    except (RuntimeError, subprocess.TimeoutExpired, OSError) as delete_error:
        try:
            current = cluster.kubectl(
                "get", "pod", name, "--ignore-not-found", "-o", "jsonpath={.metadata.uid}", namespace=namespace
            ).stdout.strip()
        except (RuntimeError, subprocess.TimeoutExpired, OSError) as reread_error:
            delete_error.add_note(f"re-reading Pod {name} also failed: {reread_error!r}")
            raise delete_error from reread_error
        if current == uid:
            raise


@contextmanager
def created_pod(cluster: OwnedCluster, manifest: dict[str, Any], *, namespace: str) -> Iterator[dict[str, Any]]:
    """Create a bare Pod, yield it as the API server admitted it, and delete that incarnation on exit.

    For workloads the launcher cannot express, such as a Pod with its own labels. Deletion is preconditioned on the
    admitted UID, so it cannot remove a replacement with the same name, and it does not wait for the Pod to go. A
    deletion failure fails a body that succeeded; when the body failed, it is added as a note on that failure
    instead, so it cannot replace the scenario's own failure.

    A failed create may still have reached the server, for example when its response timed out. As the launcher
    does, the Pod carries a per-call ownership label, so this recovers a Pod it created by name and that label and
    deletes that exact UID before the create failure propagates.
    """
    if manifest.get("kind") != "Pod":
        raise ValueError(f"created_pod creates Pods, not {manifest.get('kind')}")
    name, owner = manifest["metadata"]["name"], uuid4().hex
    labels = {**manifest["metadata"].get("labels", {}), SCENARIO_OWNER_LABEL: owner}
    labeled = {**manifest, "metadata": {**manifest["metadata"], "labels": labels}}
    try:
        created = cluster.kubectl("create", "-f", "-", "-o", "json", namespace=namespace, stdin=json.dumps(labeled))
        admitted = json.loads(created.stdout)
    except BaseException as error:
        try:
            found = cluster.kubectl("get", "pod", name, "--ignore-not-found", "-o", "json", namespace=namespace).stdout
            possibly_created = json.loads(found) if found.strip() else None
            if possibly_created and possibly_created["metadata"].get("labels", {}).get(SCENARIO_OWNER_LABEL) == owner:
                _delete_pod_incarnation(cluster, namespace, possibly_created)
        except Exception as cleanup_error:  # noqa: BLE001 - the create failure must propagate unchanged
            error.add_note(f"cleanup of possibly created Pod {name} failed: {cleanup_error!r}")
        raise
    try:
        yield admitted
    except BaseException as error:
        try:
            _delete_pod_incarnation(cluster, namespace, admitted)
        except (RuntimeError, subprocess.TimeoutExpired, OSError) as cleanup:
            error.add_note(f"cleanup of Pod {admitted['metadata']['name']} failed: {cleanup!r}")
        raise
    _delete_pod_incarnation(cluster, namespace, admitted)


def ready_pod(cluster: OwnedCluster, *, namespace: str, name: str, timeout: str = "120s") -> dict[str, Any]:
    """Wait up to `timeout` for the Pod to be Ready, then return it, including its UID and node."""
    cluster.kubectl("wait", "--for=condition=Ready", f"pod/{name}", f"--timeout={timeout}", namespace=namespace)
    return json.loads(cluster.kubectl("get", "pod", name, "-o", "json", namespace=namespace).stdout)
