# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from datetime import UTC, datetime
from unittest.mock import Mock, call

import pytest
from recovery_libs.advice.requeue import check_max_requeue_reached
from recovery_libs.schema.aps_spec.spec import ApsSlurmJobSpec
from recovery_libs.schema.job_manager.constants import INFINITE_SYSTEM_REQUEUE_LIMIT
from recovery_libs.schema.job_manager.models import JobCheckpointInfo, SlurmJobExecutionStatus, SystemRequeueConfig
from recovery_libs.storage.dataclass import SlurmJobFinalStates
from recovery_libs.tests.advice.helpers import random_job_execution_status


def test_check_max_requeue_reached_when_under_limit():
    status = random_job_execution_status(job_id="12345", job_attempt_index=1)
    status.aps_spec = ApsSlurmJobSpec(max_requeue_times=5)

    reached, _ = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(max_requeue_times=10),
        get_jobs=lambda **kwargs: [],
    )

    assert reached is False


def test_check_max_requeue_reached_when_attempt_exceeds_limit():
    status = random_job_execution_status(job_id="12345", job_attempt_index=3)
    status.aps_spec = ApsSlurmJobSpec(max_requeue_times=3)

    reached, message = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(max_requeue_times=10),
        get_jobs=lambda **kwargs: [],
    )

    assert reached is True
    assert "requeue limit" in message


def test_check_max_requeue_reached_completed_when_requeue_on_completion_disabled():
    status = random_job_execution_status(job_id="12345", job_attempt_index=0, state=SlurmJobFinalStates.COMPLETED)
    status.aps_spec = ApsSlurmJobSpec(requeue_on_completion=False)

    reached, message = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(requeue_on_completion=True),
        get_jobs=lambda **kwargs: [],
    )

    assert reached is True
    assert "COMPLETED" in message


def test_check_max_requeue_reached_unlimited_system_limit():
    status = random_job_execution_status(job_id="12345", job_attempt_index=99)

    reached, _ = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(max_requeue_times=INFINITE_SYSTEM_REQUEUE_LIMIT),
        get_jobs=lambda **kwargs: [],
    )

    assert reached is False


@pytest.mark.parametrize(
    ("system_limit", "attempt_index", "expected_reached"),
    [(3, 2, False), (3, 3, True), (5, 4, False), (5, 5, True)],
)
def test_job_without_its_own_limit_stops_at_system_limit(system_limit, attempt_index, expected_reached):
    """A job that sets no requeue limit is stopped by the system limit, on the attempt that reaches it."""
    status = random_job_execution_status(
        job_id="12345", job_attempt_index=attempt_index, state=SlurmJobFinalStates.FAILED
    )
    assert status.aps_spec.max_requeue_times is None

    reached, _ = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(max_requeue_times=system_limit),
        get_jobs=lambda **kwargs: [],
    )

    assert reached is expected_reached


def test_check_max_requeue_reached_checkpoint_early_stop():
    status = random_job_execution_status(job_id="12345", job_attempt_index=2)
    attempts = [
        random_job_execution_status(job_id="12345", job_attempt_index=2, state="FAILED"),
        random_job_execution_status(job_id="12345", job_attempt_index=1, state="FAILED"),
    ]

    reached, message = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(
            max_requeue_times=10,
            checkpoint_based_requeue_stop_threshold=2,
        ),
        get_jobs=lambda **kwargs: attempts,
    )

    assert reached is True
    assert "checkpoint" in message.lower()


def test_check_max_requeue_reached_checkpoint_found_breaks_sequence():
    status = random_job_execution_status(job_id="12345", job_attempt_index=2)
    attempts = [
        random_job_execution_status(job_id="12345", job_attempt_index=2, state="FAILED"),
        SlurmJobExecutionStatus(
            job_id="12345",
            job_attempt_index=1,
            workflow_id="workflow-test",
            state="FAILED",
            job_name="job-name",
            submit_time="2024-01-02 00:00:00",  # type: ignore[arg-type]
            allocated_node_list=["rank0_hostname"],
            user="test_user",
            checkpoints=[JobCheckpointInfo(timestamp=datetime.now(UTC), uuid="cp-1")],
        ),
    ]

    reached, _ = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(
            max_requeue_times=10,
            checkpoint_based_requeue_stop_threshold=2,
        ),
        get_jobs=lambda **kwargs: attempts,
    )

    assert reached is False


@pytest.mark.parametrize(
    ("job_limit", "system_limit"),
    [(2, 10), (10, 2)],
    ids=["job-limit", "system-cap"],
)
def test_array_tasks_retain_independent_requeue_budgets(job_limit: int, system_limit: int):
    """An exhausted sibling cannot consume another task's job or system allowance."""
    system_config = SystemRequeueConfig(max_requeue_times=system_limit)
    for job_id, attempt_index, expected_reached in [
        ("4200_0", 2, True),
        ("4200_1", 0, False),
        ("4200_1", 1, False),
        ("4200_1", 2, True),
    ]:
        status = random_job_execution_status(job_id=job_id, job_attempt_index=attempt_index, state="FAILED")
        status.job_group_id = "4200"
        status.aps_spec = ApsSlurmJobSpec(max_requeue_times=job_limit)

        reached, _ = check_max_requeue_reached(
            status,
            system_requeue_config=system_config,
            get_jobs=lambda **kwargs: [],
        )

        assert reached is expected_reached, (job_id, attempt_index)


def test_array_checkpoint_history_uses_task_id_not_shared_job_group():
    """A sibling's saved checkpoint cannot prevent a task's checkpoint early stop."""
    task_a_history = [
        random_job_execution_status(job_id="4200_0", job_attempt_index=attempt_index, state="FAILED")
        for attempt_index in (2, 1)
    ]
    task_b_history = [
        random_job_execution_status(job_id="4200_1", job_attempt_index=attempt_index, state="FAILED")
        for attempt_index in (1, 0)
    ]
    for status in task_a_history + task_b_history:
        status.job_group_id = "4200"
        status.aps_spec = ApsSlurmJobSpec(max_requeue_times=10)
    task_b_history[1].checkpoints = [JobCheckpointInfo(timestamp=datetime.now(UTC), uuid="task-b-checkpoint")]
    get_jobs = Mock(side_effect=[task_a_history, task_b_history])
    system_config = SystemRequeueConfig(max_requeue_times=10, checkpoint_based_requeue_stop_threshold=2)

    task_a_reached, _ = check_max_requeue_reached(
        task_a_history[0], system_requeue_config=system_config, get_jobs=get_jobs
    )
    task_b_reached, _ = check_max_requeue_reached(
        task_b_history[0], system_requeue_config=system_config, get_jobs=get_jobs
    )

    assert task_a_reached is True
    assert task_b_reached is False
    assert get_jobs.call_args_list == [
        call(job_id="4200_0", sort_by="job_attempt_index:desc", limit=2, offset=0),
        call(job_id="4200_1", sort_by="job_attempt_index:desc", limit=2, offset=0),
    ]


CHECKPOINT_THRESHOLD = 3
SAVED_CHECKPOINT = JobCheckpointInfo(timestamp=datetime(2026, 1, 1, tzinfo=UTC), uuid="checkpoint")


def test_checkpoint_stop_applies_without_a_requeue_limit():
    """A job with no requeue limit still stops after the threshold of failures without a checkpoint."""
    history = [
        random_job_execution_status(job_attempt_index=attempt, state=SlurmJobFinalStates.FAILED)
        for attempt in (2, 1, 0)
    ]

    reached, _ = check_max_requeue_reached(
        history[0],
        system_requeue_config=SystemRequeueConfig(
            max_requeue_times=INFINITE_SYSTEM_REQUEUE_LIMIT,
            checkpoint_based_requeue_stop_threshold=CHECKPOINT_THRESHOLD,
        ),
        get_jobs=lambda **kwargs: history,
    )

    assert reached is True


@pytest.mark.parametrize(
    ("system_limit", "job_limit"),
    [(1, None), (INFINITE_SYSTEM_REQUEUE_LIMIT, 1)],
    ids=["system limit", "job limit"],
)
def test_saved_checkpoint_does_not_lift_a_requeue_limit(system_limit, job_limit):
    """A saved checkpoint resets the failure count, but the job still stops at its requeue limit."""
    status = random_job_execution_status(
        job_attempt_index=1,
        state=SlurmJobFinalStates.FAILED,
        max_requeue_times=job_limit,
        checkpoints=[SAVED_CHECKPOINT],
    )
    history = [status, random_job_execution_status(job_attempt_index=0, state=SlurmJobFinalStates.FAILED)]

    reached, _ = check_max_requeue_reached(
        status,
        system_requeue_config=SystemRequeueConfig(
            max_requeue_times=system_limit,
            checkpoint_based_requeue_stop_threshold=CHECKPOINT_THRESHOLD,
        ),
        get_jobs=lambda **kwargs: history,
    )

    assert reached is True
