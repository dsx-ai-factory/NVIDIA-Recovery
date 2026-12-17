# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Kubernetes node-fault injection must report, never replace, the failure that stopped it."""

from __future__ import annotations

import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from e2e_harness.faults import inject_kubernetes_node_syslog


class InjectorCluster:
    """Fails the injector's readiness wait, and fails its cleanup with `cleanup_error`."""

    def __init__(self, cleanup_error: BaseException) -> None:
        self.cleanup_error = cleanup_error

    def kubectl(self, *args: str, **_: Any) -> subprocess.CompletedProcess[str]:
        """Succeed for creation, fail the readiness wait, and raise `cleanup_error` for deletion."""
        if args[0] == "wait":
            raise subprocess.CalledProcessError(1, ["kubectl", *args], stderr="pod never succeeded")
        if args[0] == "delete":
            raise self.cleanup_error
        return subprocess.CompletedProcess(["kubectl", *args], 0, "", "")


@pytest.mark.parametrize(
    "cleanup_error",
    [subprocess.TimeoutExpired(["kubectl", "delete"], 180), FileNotFoundError("kubectl")],
    ids=["timeout", "unlaunchable"],
)
def test_injector_cleanup_failure_is_a_note_on_the_original_error(cleanup_error: BaseException) -> None:
    action = inject_kubernetes_node_syslog(
        InjectorCluster(cleanup_error),  # type: ignore[arg-type]
        namespace="recovery-dev",
        kernel_log=Path("kern.log"),
        marker="HEIMDALL_E2E_SYSLOG_0123456789abcdef0123456789abcdef",
    )
    run: Any = SimpleNamespace(job=SimpleNamespace(nodes=("worker-1",)))

    with pytest.raises(subprocess.CalledProcessError) as raised:
        action(run)

    # The original failure propagates unchanged, and the cleanup failure is reported on it.
    assert raised.value.stderr == "pod never succeeded"
    assert getattr(raised.value, "__notes__", None)
