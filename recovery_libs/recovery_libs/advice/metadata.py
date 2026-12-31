# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from collections.abc import Mapping

from recovery_libs.schema.job_manager.kubernetes_identity import is_direct_kubernetes_observation

SCHEDULER_METADATA_SCHEDULER_KEY = "scheduler"
SCHEDULER_SLURM = "slurm"
SCHEDULER_KUBERNETES = "kubernetes"


def ensure_advice_scheduler_metadata(
    metadata: Mapping[str, object] | None,
    *,
    job_metadata: Mapping[str, object] | None = None,
) -> dict:
    """Return Advice scheduler metadata that names the scheduler owning the attempt.

    Job Manager stamps ``scheduler=slurm`` so the Slurm Advisor Controller
    treats its Advice as owned even before the controller registers the job.
    An attempt published by direct Kubernetes discovery is stamped
    ``scheduler=kubernetes`` instead: relabeling it would hand Kubernetes
    Advice to the Slurm controller.

    Ownership comes from ``job_metadata``, the authoritative job record, when
    given. Callers that rebuild existing Advice must pass it, so stale Advice
    metadata cannot transfer ownership. Other Advice metadata is preserved.
    Without it, ``metadata`` decides. Only discovered workloads, which carry a
    workload UID, are Kubernetes-owned; a bare ``scheduler=kubernetes`` claim
    keeps the Slurm stamp.
    """
    result = dict(metadata or {})
    owner = metadata if job_metadata is None else job_metadata
    result[SCHEDULER_METADATA_SCHEDULER_KEY] = (
        SCHEDULER_KUBERNETES if is_direct_kubernetes_observation(owner) else SCHEDULER_SLURM
    )
    return result
