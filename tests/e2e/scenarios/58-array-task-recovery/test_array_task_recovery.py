# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Qualify independent Slurm task recovery using scheduler, log, and HTTP evidence."""

from collections.abc import Iterator
from pathlib import Path

import pytest
from e2e_harness import audit
from e2e_harness.actions import restart, shared_directory, staging_directory, touch_file
from e2e_harness.checks import (
    accounted,
    advice_reason,
    audit_trail,
    gateway_attempt_audits,
    job_state,
    log_line,
    no_advice,
    no_recovery_actions,
    recorded_attempt,
    state_based_crash,
    terminated_advice,
)
from e2e_harness.config import E2EConfig
from e2e_harness.retry_policy import system_retry_limit
from e2e_harness.services import E2EServices
from e2e_harness.stages import LIMIT_SETTLE_SECONDS
from e2e_harness.workloads import SCHEDULER_BOUNDARY_RECOVERY, recovery_metadata, slurm_batch
from recovery_libs.testing.launch.jobs import JobNotFound, JobSpec, JobState
from recovery_libs.testing.scenario import Evidence, Run, Scenario, Step, act, consistently, eventually, on
from recovery_libs.testing.scenario_plugin import scenario

pytestmark = pytest.mark.exclusive


@pytest.fixture(autouse=True)
def array_retry_policy(
    request: pytest.FixtureRequest, e2e_config: E2EConfig, scenario_services: E2EServices
) -> Iterator[None]:
    """Run against the action-enabled disposable stack and restore its retry policy on exit."""
    if e2e_config.profile != "advisor-act":
        pytest.skip("array recovery requires the action-enabled advisor profile")
    if request.config.getoption("launcher") not in {"slurm-kubectl", "slurm-ssh"}:
        pytest.skip("this scenario submits a Slurm batch script with sbatch array directives")
    policy = request.node.get_closest_marker("retry_policy")
    assert policy is not None
    with system_retry_limit(
        scenario_services.stack, scenario_services, job_manager=e2e_config.workload_name("job-manager"), **policy.kwargs
    ):
        yield


@scenario
@pytest.mark.retry_policy(limit=2)
def test_array_tasks_keep_independent_retry_budgets_after_controller_restart(
    e2e_config: E2EConfig,
) -> Scenario[E2EServices]:
    """The array-ID collision task exhausts its capped budget while its sibling still has a full budget."""
    directory = staging_directory()
    within = e2e_config.validation_timeout(480)
    return _scenario(
        directory,
        log_name="slurm-%j.out",
        within=within,
        steps=(
            *_recover("collision", directory, attempt=0, within=within),
            act("restart Slurm Advisor Controller", restart("slurm-advisor-controller", wait_for_old_pods=True)),
            eventually(
                "sibling remains on its first attempt after controller restart",
                on("sibling", job_state(JobState.RUNNING, restarts=0), recorded_attempt(state="RUNNING"), no_advice()),
                within=within,
            ),
            *_recover("collision", directory, attempt=1, within=within),
            _gate("collision", directory, 2, "fail"),
            _stopped("collision", 2, "has reached the requeue limit of 2.", within=within),
            eventually(
                "sibling is still running its original attempt when the collision task stops",
                on("sibling", job_state(JobState.RUNNING, restarts=0), no_advice(), no_recovery_actions()),
                within=within,
            ),
            *_recover("sibling", directory, attempt=0, within=within),
            _gate("sibling", directory, 1, "finish"),
            eventually(
                "sibling completes after using its own retry",
                on(
                    "sibling", job_state(JobState.COMPLETED, restarts=1), recorded_attempt(attempt=1, state="COMPLETED")
                ),
                within=within,
            ),
            eventually(
                "gateway audit reads remain scoped to each task",
                on("collision", gateway_attempt_audits(0, 1, 2)),
                on("sibling", gateway_attempt_audits(0, 1)),
                within=within,
            ),
            consistently(
                "no successor past the system cap",
                on("collision", job_state(JobState.FAILED, restarts=2), accounted(JobState.FAILED, restarts=2)),
                for_seconds=LIMIT_SETTLE_SECONDS,
            ),
        ),
    )


@scenario
@pytest.mark.retry_policy(limit=3, checkpoint_threshold=1)
@pytest.mark.parametrize("identity", ["raw", "composite"])
def test_array_task_checkpoint_only_advances_its_own_attempt(
    e2e_config: E2EConfig, identity: str
) -> Scenario[E2EServices]:
    """A save permits one task's retry and an ingested load gives neither task saved progress."""
    directory = staging_directory()
    within = e2e_config.validation_timeout(480)
    log_label = _raw_job_id if identity == "raw" else None
    return _scenario(
        directory,
        log_name="slurm-%j.out" if identity == "raw" else "slurm-%A_%a.out",
        within=within,
        steps=(
            _gate("collision", directory, 0, "save"),
            eventually(
                "only the emitting task records saved progress",
                on(
                    "collision",
                    log_line("Done saving distributed checkpoint", job_id=log_label),
                    recorded_attempt(state="RUNNING", checkpointed=True),
                ),
                on("sibling", recorded_attempt(state="RUNNING", checkpointed=False)),
                within=within,
            ),
            *_recover("collision", directory, attempt=0, within=within),
            _gate("sibling", directory, 0, "fail"),
            _stopped("sibling", 0, "checkpoint in the last 1 consecutive qualified failed attempts", within=within),
            _gate("collision", directory, 1, "load"),
            eventually(
                "collector sees the restore on the successor's shared log",
                on(
                    "collision",
                    log_line("Done restoring checkpoint", job_id=log_label),
                ),
                within=within,
            ),
            _gate("collision", directory, 1, "fail"),
            _stopped("collision", 1, "checkpoint in the last 1 consecutive qualified failed attempts", within=within),
            consistently(
                "only the original save supplies progress",
                on(
                    "collision",
                    job_state(JobState.FAILED, restarts=1),
                    accounted(JobState.FAILED, restarts=1),
                    recorded_attempt(attempt=0, state="FAILED", checkpointed=True),
                    recorded_attempt(attempt=1, state="FAILED", checkpointed=False),
                ),
                on(
                    "sibling",
                    job_state(JobState.FAILED, restarts=0),
                    accounted(JobState.FAILED, restarts=0),
                    recorded_attempt(state="FAILED", checkpointed=False),
                ),
                for_seconds=LIMIT_SETTLE_SECONDS,
            ),
        ),
    )


def _scenario(
    directory: str, *, log_name: str, within: float, steps: tuple[Step[E2EServices], ...]
) -> Scenario[E2EServices]:
    workload = slurm_batch(Path(__file__).with_name("job.sh"))
    workload["script"] = workload["script"].replace("ARRAY_TASK_LOG", log_name)
    return Scenario(
        name="58-array-task-recovery",
        job=JobSpec(
            name="array-task-recovery",
            workload=workload,
            environment={"GATE_DIRECTORY": directory},
            metadata=recovery_metadata(
                SCHEDULER_BOUNDARY_RECOVERY,
                {"max_requeue_times": 3, "requeue_on_completion": False, "log_file_paths_shared_across_attempts": True},
            ),
        ),
        setup=(act("stage task gates", shared_directory(directory)),),
        stages=(
            eventually("two concrete tasks registered under the same array", _registered_tasks, within=within),
            act("focus on distinct task selectors", _bind_tasks),
            *steps,
        ),
    )


def _registered_tasks(run: Run[E2EServices]) -> Evidence:
    group_id = run.job.job_id
    rows = run.services.job_manager.group_attempts(job_group_id=group_id).json()["statuses"]
    ids = {f"{group_id}_0", f"{group_id}_1"}
    if len(rows) != len(ids) or {row["job_id"] for row in rows} != ids:
        return Evidence(False, f"array {group_id} has persisted task IDs {[row['job_id'] for row in rows]}")
    for row in rows:
        job_id = row["job_id"]
        try:
            job = run.launcher.get(job_id=job_id)
        except JobNotFound:
            return Evidence(False, f"Slurm has not materialized task {job_id}")
        metadata = row["schedulerMetadata"]
        assert row["job_group_id"] == group_id
        assert row["job_attempt_index"] == 0
        assert row["heimdall_job_id"] == audit.heimdall_job_id(job_id, 0)
        assert metadata["slurm_job_id"] == job_id
        assert metadata["slurm_array_job_id"] == group_id
        assert metadata["slurm_array_task_id"] == job_id.rsplit("_", 1)[1]
        assert metadata["slurm_raw_job_id"] == str(job.metadata["job_id"])
        if job.state is not JobState.RUNNING or row["state"] != "RUNNING":
            return Evidence(False, f"{job_id} has not reached RUNNING in Slurm and Job Manager")
    return Evidence(True, f"array {group_id} has two separate attempt-zero records")


def _bind_tasks(run: Run[E2EServices]) -> Run[E2EServices]:
    group_id = run.job.job_id
    roles = set()
    for index in range(2):
        job = run.launcher.get(job_id=f"{group_id}_{index}")
        role = "collision" if str(job.metadata["job_id"]) == group_id else "sibling"
        assert role not in roles, f"array {group_id} must have exactly one task with the parent as its raw ID"
        roles.add(role)
        run = run.launched(role, job)
    return run


def _raw_job_id(run: Run[E2EServices]) -> str:
    return str(run.job.metadata["job_id"])


def _gate(role: str, directory: str, attempt: int, instruction: str) -> Step[E2EServices]:
    def send(run: Run[E2EServices]) -> None:
        task = run.jobs[role].job_id.rsplit("_", 1)[1]
        touch_file(f"{directory}/{task}.{attempt}.{instruction}")(run)

    return act(f"{instruction} {role} attempt {attempt}", send)


def _recover(role: str, directory: str, *, attempt: int, within: float) -> tuple[Step[E2EServices], ...]:
    return (
        _gate(role, directory, attempt, "fail"),
        eventually(
            f"{role} recovered to attempt {attempt + 1}",
            on(
                role,
                job_state(JobState.RUNNING, restarts=attempt + 1),
                recorded_attempt(attempt=attempt + 1, state="RUNNING", checkpointed=False),
                state_based_crash(attempt=attempt),
                audit_trail(
                    lambda job: (
                        audit.advice_reached_event(job, attempt=attempt, state="Restarted", cause="CRASH"),
                        audit.scheduler_action_event(job, attempt=attempt, action="slurm.requeue_hold"),
                        audit.scheduler_action_event(job, attempt=attempt, action="slurm.release"),
                    ),
                    attempt=attempt,
                ),
            ),
            within=within,
        ),
    )


def _stopped(role: str, attempt: int, reason: str, *, within: float) -> Step[E2EServices]:
    return eventually(
        f"{role} stops on attempt {attempt}",
        on(
            role,
            job_state(JobState.FAILED, restarts=attempt),
            accounted(JobState.FAILED, restarts=attempt),
            terminated_advice(attempt=attempt),
            advice_reason(reason, attempt=attempt),
            audit_trail(
                lambda job: (
                    audit.advice_reached_event(job, attempt=attempt, state="Terminated", cause="max_requeue_reached"),
                ),
                attempt=attempt,
            ),
        ),
        within=within,
    )
