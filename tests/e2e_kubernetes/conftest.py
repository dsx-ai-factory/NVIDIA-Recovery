# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Bind foundation scenarios to JobSet without deploying infrastructure from pytest."""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import pytest
from e2e_harness.advice_operator import AdviceOperatorServices
from e2e_harness.kubernetes import ClusterNotOwned, OwnedCluster, owned_cluster_from_environment
from e2e_harness.recovery_client import LogsApi, RecoveryClient, ServiceUrls, open_recovery_client, traced_http
from recovery_libs.testing.kubernetes import port_forward
from recovery_libs.testing.launch.jobs import Job, JobSpec
from recovery_libs.testing.launch.kubernetes import KubectlJobSetClient
from recovery_libs.testing.launch.launcher import Launcher, launcher_named
from recovery_libs.testing.stack_lock import stack_access as hold_stack

LOG_SERVICE = ("recovery-dev", "loki-gateway", 80)
"""The namespace, Service, and port of the profile's Loki, which every profile deploys."""

pytest_plugins = [
    "recovery_libs.testing.launch.pytest_plugin",
    "recovery_libs.testing.scenario_plugin",
    "recovery_libs.testing.trace_export",
]


def pytest_addoption(parser: pytest.Parser) -> None:
    """Enable tests that require the opt-in recovery stack; dev.sh passes it when the stack is selected."""
    parser.addoption(
        "--recovery-stack",
        action="store_true",
        help="Run scenarios that need the opt-in recovery stack (KUBERNETES_DEV_RECOVERY_STACK).",
    )


def pytest_configure(config: pytest.Config) -> None:
    """Register the marker for scenarios that need the opt-in recovery stack."""
    config.addinivalue_line("markers", "recovery_stack: requires the opt-in Kind recovery stack")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip recovery-stack scenarios unless the run says the stack is deployed."""
    if config.getoption("--recovery-stack"):
        return
    skip = pytest.mark.skip(reason="requires the opt-in recovery stack; enable with --recovery-stack")
    for item in items:
        if item.get_closest_marker("recovery_stack"):
            item.add_marker(skip)


@pytest.fixture(scope="session")
def owned_cluster() -> OwnedCluster:
    """The verified owned development cluster; every scenario's Kubernetes access goes through it."""
    try:
        return owned_cluster_from_environment()
    except ClusterNotOwned as error:
        raise pytest.UsageError(f"{error}; run through deploy/tilt/kubernetes/dev.sh test") from error


@pytest.fixture(autouse=True)
def stack_access(request: pytest.FixtureRequest, owned_cluster: OwnedCluster) -> Iterator[None]:
    """Run exclusive scenarios alone; others share the cluster.

    The lock lives in the cluster's stable state directory, beside its kubeconfig, so it also spans concurrent
    `dev.sh test` invocations and pytest-xdist workers, whose base temporary directories differ.
    """
    lock_path = owned_cluster.kubeconfig.parent / "e2e-stack.lock"
    with hold_stack(lock_path, exclusive=request.node.get_closest_marker("exclusive") is not None):
        yield


class DiagnosticLauncher:
    """Capture owned workload evidence before deletion, including successful runs.

    The runner deletes active jobs before pytest reports the outcome. Capturing at
    that boundary preserves failure evidence; fixture teardown also deletes jobs
    that became terminal before the runner cleaned up.
    """

    def __init__(self, delegate: Any, directory: Path) -> None:
        self.delegate = delegate
        self.directory = directory
        self.owned: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self.delegate, name)

    def submit(self, spec: JobSpec) -> Job:
        """Remember the identity returned by successful submission."""
        job = self.delegate.submit(spec)
        self.owned.append(job.job_id)
        return job

    def cancel(self, *, job_id: str) -> None:
        """Save diagnostics once, without letting a diagnostic failure prevent cleanup."""
        destination = self.directory / (job_id.replace("/", "_") + ".json")
        try:
            if not destination.exists():
                try:
                    evidence = self.delegate.diagnostics(job_id=job_id)
                except Exception as error:  # noqa: BLE001 - diagnostics must never prevent owned cleanup
                    evidence = {"diagnostics_error": repr(error), "job_id": job_id}
                destination.write_text(json.dumps(evidence, indent=2, default=str) + "\n")
        finally:
            self.delegate.cancel(job_id=job_id)


@pytest.fixture
def launcher(pytestconfig: pytest.Config, tmp_path: Path, owned_cluster: OwnedCluster) -> Iterator[Launcher]:
    """Use a distinct launcher owner for every test and retain its diagnostic artifacts.

    The launcher selects its context by name and inherits KUBECONFIG, which `owned_cluster` verified.
    """
    selected = pytestconfig.getoption("launcher")
    if selected != "kubernetes-jobset":
        raise pytest.UsageError("Kubernetes foundation tests require --launcher=kubernetes-jobset")
    tracked = DiagnosticLauncher(launcher_named(selected), tmp_path)
    yield tracked
    errors = []
    for job_id in tracked.owned:
        try:
            tracked.cancel(job_id=job_id)
        except Exception as error:  # noqa: BLE001 - attempt cleanup of every owned workload
            errors.append(error)
    if errors:
        raise ExceptionGroup("owned Kubernetes workload cleanup failed", errors)


@pytest.fixture
def recovery_services(owned_cluster: OwnedCluster) -> Iterator[RecoveryClient]:
    """Reach the recovery stack through loopback port-forwards to its Services in the owned cluster.

    Port-forwarding selects the kubeconfig's current context, which `owned_cluster` verified.
    """
    kubeconfig = str(owned_cluster.kubeconfig)
    services = {
        "job_manager": ("nvidia-recovery", "job-manager", 8080),
        "notifications": ("nvidia-recovery", "nvidia-recovery-notifications", 8080),
        "gateway": ("nvidia-recovery", "nvidia-recovery-api-gateway", 8080),
        "logs": LOG_SERVICE,
    }
    with ExitStack() as stack:
        urls = {
            name: stack.enter_context(
                port_forward(namespace=namespace, service=service, port=port, kubeconfig=kubeconfig)
            )
            for name, (namespace, service, port) in services.items()
        }
        # No Slurm Advisor Controller runs in this profile and these scenarios never read it.
        with open_recovery_client(ServiceUrls(**urls, controller="http://127.0.0.1:9"), log_backend="loki") as client:
            yield client


@pytest.fixture
def collected_logs(owned_cluster: OwnedCluster) -> Iterator[LogsApi]:
    """Read the profile's Loki through a loopback port-forward, for tests that need no recovery stack."""
    namespace, service, port = LOG_SERVICE
    with (
        port_forward(namespace=namespace, service=service, port=port, kubeconfig=str(owned_cluster.kubeconfig)) as url,
        traced_http(url, timeout=30.0) as http,
    ):
        yield LogsApi(http, backend="loki")


@pytest.fixture
def scenario_services(
    tmp_path: Path, request: pytest.FixtureRequest
) -> Iterator[AdviceOperatorServices | RecoveryClient | None]:
    """Bind operator and recovery scenarios to externally deployed services; foundation stays standalone."""
    if request.node.get_closest_marker("recovery_stack"):
        yield request.getfixturevalue("recovery_services")
        return
    if request.node.path.name != "test_advice_operator.py":
        yield None
        return
    endpoint = os.environ.get("ADVICE_FIXTURE_URL")
    if not endpoint:
        raise pytest.UsageError("ADVICE_FIXTURE_URL is required; use deploy/tilt/kubernetes/dev.sh test")
    context = os.environ.get("LAUNCHER_KUBERNETES_JOBSET_CONTEXT")
    if not context:
        raise pytest.UsageError("LAUNCHER_KUBERNETES_JOBSET_CONTEXT must name the owned development cluster")
    services = AdviceOperatorServices(
        KubectlJobSetClient(
            context=context,
            namespace=os.environ.get("LAUNCHER_KUBERNETES_JOBSET_NAMESPACE", "recovery-dev"),
        ),
        endpoint,
        tmp_path,
    )
    try:
        yield services
    finally:
        services.close()
