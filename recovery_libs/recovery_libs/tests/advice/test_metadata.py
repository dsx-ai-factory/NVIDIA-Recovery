# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from recovery_libs.advice.metadata import (
    SCHEDULER_METADATA_SCHEDULER_KEY,
    SCHEDULER_SLURM,
    ensure_advice_scheduler_metadata,
)


def test_ensure_advice_scheduler_metadata_from_none():
    assert ensure_advice_scheduler_metadata(None) == {SCHEDULER_METADATA_SCHEDULER_KEY: SCHEDULER_SLURM}


def test_ensure_advice_scheduler_metadata_from_empty_dict():
    assert ensure_advice_scheduler_metadata({}) == {SCHEDULER_METADATA_SCHEDULER_KEY: SCHEDULER_SLURM}


def test_ensure_advice_scheduler_metadata_merges_existing_keys():
    metadata = {"namespace": "training", "kind": "MPIJob"}
    assert ensure_advice_scheduler_metadata(metadata) == {
        "namespace": "training",
        "kind": "MPIJob",
        SCHEDULER_METADATA_SCHEDULER_KEY: SCHEDULER_SLURM,
    }


def test_ensure_advice_scheduler_metadata_preserves_slurm_scheduler():
    metadata = {SCHEDULER_METADATA_SCHEDULER_KEY: SCHEDULER_SLURM, "managed_by": "slurm-advisor-controller"}
    assert ensure_advice_scheduler_metadata(metadata) == metadata


def test_ensure_advice_scheduler_metadata_overwrites_kubernetes_without_workload_identity():
    """A producer that only claims Kubernetes keeps the Slurm ownership stamp."""
    metadata = {SCHEDULER_METADATA_SCHEDULER_KEY: "kubernetes"}
    assert ensure_advice_scheduler_metadata(metadata)[SCHEDULER_METADATA_SCHEDULER_KEY] == SCHEDULER_SLURM


def test_ensure_advice_scheduler_metadata_preserves_discovered_kubernetes_workload():
    """Advice for a discovered workload must not be handed to the Slurm Advisor Controller."""
    metadata = {
        SCHEDULER_METADATA_SCHEDULER_KEY: "kubernetes",
        "workload_uid": "0b9c1f9e-7d1c-4c1b-9a43-2f3f0f6a5e10",
        "namespace": "training",
        "job_kind": "JobSet",
    }
    assert ensure_advice_scheduler_metadata(metadata) == metadata


def test_ensure_advice_scheduler_metadata_takes_ownership_from_the_job_record():
    """Existing Advice metadata cannot move ownership away from the job's own scheduler."""
    stale = {SCHEDULER_METADATA_SCHEDULER_KEY: "kubernetes", "workload_uid": "uid", "environment": "prod"}
    result = ensure_advice_scheduler_metadata(stale, job_metadata={SCHEDULER_METADATA_SCHEDULER_KEY: SCHEDULER_SLURM})
    assert result == {**stale, SCHEDULER_METADATA_SCHEDULER_KEY: SCHEDULER_SLURM}

    discovered = {SCHEDULER_METADATA_SCHEDULER_KEY: "kubernetes", "workload_uid": "uid"}
    result = ensure_advice_scheduler_metadata({"environment": "prod"}, job_metadata=discovered)
    assert result == {"environment": "prod", SCHEDULER_METADATA_SCHEDULER_KEY: "kubernetes"}
