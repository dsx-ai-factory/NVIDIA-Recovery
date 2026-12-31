# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Identity evidence for enrolled Kubernetes workloads on the opt-in recovery stack.

Recovery identifies an enrolled workload by the job UUID that enrollment admission stamps on it, not by the
launcher's namespace/name/UID handle. These helpers read that identity from the launcher's snapshot.
"""

from __future__ import annotations

import uuid
from dataclasses import replace

from recovery_libs.testing.launch.jobs import Job
from recovery_libs.testing.scenario import Check, Evidence, Run

from e2e_harness.kubernetes import JOB_ID_LABEL
from e2e_harness.recovery_client import RecoveryClient


def recovery_job_id(job: Job) -> str | None:
    """The job ID that enrollment admission stamped on the workload."""
    return job.metadata.get("workload", {}).get("metadata", {}).get("labels", {}).get(JOB_ID_LABEL)


def as_recovery_job(check: Check[RecoveryClient]) -> Check[RecoveryClient]:
    """Run a shared Recovery check against the admission job ID instead of the launcher's object handle."""

    def adapted(run: Run[RecoveryClient]) -> Evidence:
        job_id = recovery_job_id(run.job)
        if not job_id:
            return Evidence(False, f"workload {run.job.name} carries no {JOB_ID_LABEL}")
        return check(replace(run, jobs={**run.jobs, run.role: replace(run.job, job_id=job_id)}))

    return adapted


def enrolled(run: Run[RecoveryClient]) -> Evidence:
    """Admission stamped one canonical job UUID on the JobSet and its Pod template."""
    job_id = recovery_job_id(run.job)
    template = run.job.metadata["workload"]["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
    template_id = template.get("metadata", {}).get("labels", {}).get(JOB_ID_LABEL)
    canonical = job_id is not None and str(uuid.UUID(job_id)) == job_id
    return Evidence(canonical and template_id == job_id, f"JobSet job ID {job_id}, Pod template job ID {template_id}")
