# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Kubectl access to the owned Kind development cluster, verified the way deploy/tilt/kubernetes/dev.sh does."""

from __future__ import annotations

import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path

JOB_ID_LABEL = "recovery.nvidia.com/job-id"
"""The label enrollment admission stamps on an opted-in workload and each of its Pod templates."""

REPOSITORY = Path(__file__).resolve().parents[2]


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
        """Run one bounded kubectl command against this cluster."""
        return subprocess.run(
            self.argv(*args, namespace=namespace),
            input=stdin,
            capture_output=True,
            text=True,
            check=check,
            timeout=180,
        )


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
