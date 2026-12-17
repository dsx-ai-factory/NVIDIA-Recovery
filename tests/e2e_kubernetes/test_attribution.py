# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Follow a node fault on an enrolled JobSet to finalized restart Advice through production interfaces.

The fault mirrors Slurm scenario 42: the shared syslog injector writes the XID 79 kernel fixture to the worker's
node, and the worker then prints a crash line on stdout. Attribution uses the same upstream provider as the Slurm
E2E. Watcher stamps the anomaly with the attempt it resolves from Job Manager, and Job Manager binds it by that
attempt. The scenario stops once Job Manager serves finalized Advice; nothing applies it to the workload.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from e2e_harness import audit
from e2e_harness.checks import audit_trail, hardware_attribution, job_state, single_node, watcher_anomaly
from e2e_harness.faults import inject_kubernetes_node_syslog, release_kubernetes_workload
from e2e_harness.kubernetes import JOB_ID_LABEL, REPOSITORY, OwnedCluster
from e2e_harness.log_backend import decode_log_response
from e2e_harness.recovery_client import RecoveryApiError, RecoveryClient
from recovery_libs.schema.watcher.model import Event
from recovery_libs.testing.launch.jobs import Job, JobSpec, JobState
from recovery_libs.testing.scenario import Check, Evidence, Run, Scenario, act, eventually
from recovery_libs.testing.scenario_plugin import scenario

KERNEL_FIXTURE = REPOSITORY / "tests/e2e/scenarios/42-fault-inject-xid-79/kern.log"
XID_79_LINE = "GPU has fallen off the bus"
XID_79_SIGNATURE = "XID-79-GPU_HAS_FALLEN_OFF_THE_BUS"
RELEASE_FILE = "/tmp/release-crash"
NAMESPACE = os.environ.get("LAUNCHER_KUBERNETES_JOBSET_NAMESPACE", "recovery-dev")

# The injected node fault is visible to every attempt on that node, so no other scenario may run beside it.
pytestmark = [pytest.mark.recovery_stack, pytest.mark.exclusive]


def recovery_job_id(job: Job) -> str | None:
    """The job ID that enrollment admission stamped on the JobSet."""
    return job.metadata.get("workload", {}).get("metadata", {}).get("labels", {}).get(JOB_ID_LABEL)


def as_recovery_job(check: Check[RecoveryClient]) -> Check[RecoveryClient]:
    """Run a shared Recovery check against the admission job ID instead of the launcher's object handle."""

    def adapted(run: Run[RecoveryClient]) -> Evidence:
        job_id = recovery_job_id(run.job)
        if not job_id:
            return Evidence(False, f"JobSet {run.job.name} carries no {JOB_ID_LABEL}")
        return check(replace(run, jobs={**run.jobs, run.role: replace(run.job, job_id=job_id)}))

    return adapted


def worker_node(run: Run[RecoveryClient]) -> str:
    """The single node the owned worker Pod runs on."""
    (node,) = run.job.nodes
    return node


def worker_pod_uid(run: Run[RecoveryClient]) -> str:
    """The UID of the owned worker Pod, which the collector reports as the record's file identity."""
    (pod,) = run.job.metadata["pods"]
    return pod["metadata"]["uid"]


def attempt_status(run: Run[RecoveryClient]) -> dict | None:
    """Job Manager's attempt 0 for the admission job ID, or None before discovery records it."""
    try:
        return run.services.job_manager.job_status(job_id=recovery_job_id(run.job) or "", attempt=0).json()
    except RecoveryApiError as error:
        if error.status_code == 404:
            return None
        raise


def enrolled(run: Run[RecoveryClient]) -> Evidence:
    """Admission stamped one canonical job UUID on the JobSet and its Pod template."""
    job_id = recovery_job_id(run.job)
    template = run.job.metadata["workload"]["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]
    template_id = template.get("metadata", {}).get("labels", {}).get(JOB_ID_LABEL)
    canonical = job_id is not None and str(uuid.UUID(job_id)) == job_id
    return Evidence(canonical and template_id == job_id, f"JobSet job ID {job_id}, Pod template job ID {template_id}")


def discovered(run: Run[RecoveryClient]) -> Evidence:
    """Job Manager has discovery's started attempt 0 for this exact JobSet, placed on the worker's node."""
    status = attempt_status(run)
    if status is None:
        return Evidence(False, f"attempt 0 of {recovery_job_id(run.job)} not recorded yet")
    metadata = status.get("schedulerMetadata") or {}
    expected = {
        "scheduler": "kubernetes",
        "workload_uid": run.job.metadata["workload"]["metadata"]["uid"],
        "job_kind": "JobSet",
        "job_name": run.job.name,
    }
    observed = {key: metadata.get(key) for key in expected}
    held = (
        status.get("job_attempt_index") == 0
        and observed == expected
        and status.get("allocated_node_list") == list(run.job.nodes)
        # Watcher and Job Manager bind source timestamps to an attempt only after its start is known.
        and bool(status.get("start_time"))
    )
    return Evidence(
        held,
        f"attempt {status.get('job_attempt_index')}, {observed}, nodes {status.get('allocated_node_list')}, "
        f"start {status.get('start_time')}",
    )


def node_fault_collected(marker: str) -> Check[RecoveryClient]:
    """This run's XID 79 record reached the log backend as job-free node system log of the worker's node."""

    def check(run: Run[RecoveryClient]) -> Evidence:
        node = worker_node(run)
        logs = run.services.logs
        response = logs.query(
            labels={"component": "journal", "node_name": node},
            contains=XID_79_LINE,
            start=run.submitted_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            end=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        records = [
            record for record in decode_log_response(response.text, logs.backend) if XID_79_LINE in record.message
        ]
        marked = logs.query(
            labels={"component": "journal", "node_name": node},
            contains=marker,
            start=run.submitted_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            end=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        markers = [record for record in decode_log_response(marked.text, logs.backend) if marker in record.message]
        submitted = run.submitted_at.astimezone(UTC)
        # The collector starts at the file's end, so a fault record timed inside this run was injected by it.
        in_window = [r for r in records if datetime.fromisoformat(r.observed_at) >= submitted]
        job_free = all(JOB_ID_LABEL not in r.labels and "job_id" not in r.labels for r in [*records, *markers])
        return Evidence(
            bool(in_window) and bool(markers) and job_free,
            f"{len(in_window)} XID 79 records and {len(markers)} markers for node {node} since {submitted}",
        )

    return check


def crash_identity(crash_marker: str) -> Check[RecoveryClient]:
    """The persisted Watcher event names the worker Pod as its file identity and attempt 0."""

    def check(run: Run[RecoveryClient]) -> Evidence:
        status = attempt_status(run) or {}
        events = [
            Event.model_validate_json(anomaly["original_watcher_anomaly_event"])
            for anomaly in status.get("anomalies") or []
            if anomaly.get("anomaly_type") == "CRASH" and anomaly.get("original_watcher_anomaly_event")
        ]
        observed = [
            (event.attributes.log_file_name, (event.attributes.model_extra or {}).get("slurm_job_attempt"))
            for event in events
            if event.attributes and crash_marker in str(event.body)
        ]
        expected = (worker_pod_uid(run), 0)
        # An event without a stamped attempt fails the check instead of raising.
        held = bool(observed) and all(
            attempt is not None and (name, int(attempt)) == expected for name, attempt in observed
        )
        return Evidence(held, f"crash events (file, attempt): {observed}; expected {expected}")

    return check


def finalized_restart_advice(run: Run[RecoveryClient]) -> Evidence:
    """Attempt 0 has finalized Restarted Advice that keeps Kubernetes ownership and excludes the faulted node."""
    job_id = recovery_job_id(run.job) or ""
    try:
        advice = run.services.job_manager.advice(job_id=job_id, attempt=0).json()
    except RecoveryApiError as error:
        if error.status_code == 404:
            return Evidence(False, f"no Advice yet for {job_id} attempt 0")
        raise
    status = attempt_status(run) or {}
    node = worker_node(run)
    recommendation = advice.get("advice") or {}
    exclusions = (recommendation.get("nodeConstraints") or {}).get("exclusions") or []
    metadata = advice.get("schedulerMetadata") or {}
    attribution = advice.get("factAttribution") or {}
    observed = {
        "jobId": advice.get("jobId"),
        "restartCount": advice.get("restartCount"),
        "state": recommendation.get("state"),
        "finalized": recommendation.get("finalized"),
        "scheduler": metadata.get("scheduler"),
        "workload_uid": metadata.get("workload_uid"),
        "attributed_anomaly": attribution.get("anomaly_type"),
        "excludes_node": node in exclusions,
        "node_allocated": node in (status.get("allocated_node_list") or []),
    }
    expected = {
        "jobId": job_id,
        "restartCount": 0,
        "state": "Restarted",
        "finalized": True,
        "scheduler": "kubernetes",
        "workload_uid": run.job.metadata["workload"]["metadata"]["uid"],
        "attributed_anomaly": "CRASH",
        "excludes_node": True,
        "node_allocated": True,
    }
    return Evidence(observed == expected, f"Advice {observed}, exclusions {exclusions}")


def _finalized_hold(event: audit.ObservedAuditEvent) -> bool:
    """One Advice update moved a held Restarted recommendation to finalized under a newer generation."""
    old, new = event.payload.get("old_advice"), event.payload.get("new_advice")
    if not isinstance(old, Mapping) or not isinstance(new, Mapping):
        return False
    old_advice, new_advice = old.get("advice") or {}, new.get("advice") or {}
    old_generation, new_generation = old.get("generation"), new.get("generation")
    return (
        old_advice.get("state") == new_advice.get("state") == "Restarted"
        and old_advice.get("finalized") is False
        and new_advice.get("finalized") is True
        and isinstance(old_generation, int)
        and isinstance(new_generation, int)
        and new_generation > old_generation
    )


def held_then_finalized(job: audit.SubmittedJob) -> tuple[audit.EventExpectation, ...]:
    """A single update of attempt 0's Advice finalized its held restart, and the attribution exchange was audited.

    Matching the held and finalized states in one event's old and new snapshots proves they belong to the same
    Advice, in that order, rather than to two unrelated writes.
    """
    return (
        audit.EventExpectation(
            "held-restart-finalized",
            event_producer=audit.JOB_MANAGER_PRODUCER,
            event_type="advice_updated",
            event_level="recovery",
            payload_subset={
                "advice_id": audit.heimdall_job_id(job.job_id, 0),
                "job_id": job.job_id,
                "attempt_index": 0,
            },
            matcher=_finalized_hold,
        ),
        audit.adi_fast_attribution_exchange_event(job),
    )


@scenario
def test_jobset_node_fault_reaches_finalized_restart_advice(owned_cluster: OwnedCluster) -> Scenario[RecoveryClient]:
    """An XID 79 on an enrolled JobSet's node yields finalized Restarted Advice that excludes that node.

    A negative control (no fault, no Advice) needs a fresh cluster: node syslog faults persist for the node's life.
    """
    syslog_marker = f"HEIMDALL_E2E_SYSLOG_{uuid.uuid4().hex}"
    crash_marker = f"segmentation fault after XID 79 {uuid.uuid4().hex}"
    return Scenario(
        name="Kubernetes XID 79 attribution",
        job=JobSpec(
            name="xid79-attribution",
            workload={
                "image": os.environ.get("KUBERNETES_SMOKE_IMAGE", "busybox:1.37.0"),
                # Stay running after the crash line: the attempt keeps its node allocation while Recovery attributes
                # it, and no restart is applied.
                "command": [
                    "sh",
                    "-c",
                    (
                        f'echo "worker ready"; until [ -e {RELEASE_FILE} ]; do sleep 1; done; '
                        'echo "Rank0: $CRASH_MARKER, aborting"; sleep 3600'
                    ),
                ],
                "recovery_enrollment": True,
            },
            environment={"CRASH_MARKER": crash_marker},
            time_limit_minutes=30,
        ),
        stages=(
            eventually("running on one node", job_state(JobState.RUNNING), single_node(), within=180),
            eventually("enrolled at admission", enrolled, within=5),
            eventually("discovered as started attempt 0", discovered, within=120),
            act(
                "inject XID 79 into the node syslog",
                inject_kubernetes_node_syslog(
                    owned_cluster, namespace=NAMESPACE, kernel_log=KERNEL_FIXTURE, marker=syslog_marker
                ),
            ),
            eventually("this run's node fault collected", node_fault_collected(syslog_marker), within=120),
            act(
                "release the application crash",
                release_kubernetes_workload(owned_cluster, namespace=NAMESPACE, path=RELEASE_FILE),
            ),
            eventually(
                "Watcher crash bound to attempt 0",
                as_recovery_job(watcher_anomaly("CRASH", marker=crash_marker)),
                crash_identity(crash_marker),
                within=300,
            ),
            eventually(
                "node attributed",
                as_recovery_job(hardware_attribution("CONFIRMED", signature=XID_79_SIGNATURE)),
                within=300,
            ),
            eventually("finalized restart Advice", finalized_restart_advice, within=300),
            eventually(
                "held, attributed, and finalized in the audit trail",
                as_recovery_job(audit_trail(held_then_finalized)),
                within=90,
            ),
        ),
    )
