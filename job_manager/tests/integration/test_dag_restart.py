# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""DAG dependency gates survive a Job Manager restart because they live in MySQL."""

import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Event
from typing import Any
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from job_manager.main import app, load_service_config_from_path
from job_manager.service import JobManager
from recovery_libs.schema.aps_spec.spec import (
    ApsSlurmJobSpec,
    DagActionEnum,
    DagDependencyStep,
    JobReferenceById,
)
from recovery_libs.schema.job_manager.models import (
    Advice,
    AdviceState,
    DagDependencyActionStatusEnum,
    DagDependencyReasonCodeEnum,
    DagDependencyResponse,
    ListDagDependenciesResponse,
    SlurmJobExecutionStatus,
)
from recovery_libs.storage.dataclass import SlurmJobFinalStates, SlurmJobNonFinalStates
from recovery_libs.testing.storage.mysql import DB_NAME, ROOT_PASSWORD, mysql_container

import job_manager

__all__ = ["mysql_container"]

CONFIG_PATH = Path(job_manager.__file__).parent / "job_manager_config.yaml"


@pytest.fixture
def config(mysql_container) -> dict[str, Any]:
    config = load_service_config_from_path(str(CONFIG_PATH))
    config["service"]["storage"]["sql"] = {
        "host": mysql_container.get_container_host_ip(),
        "port": int(mysql_container.get_exposed_port(3306)),
        "username": "root",
        "password": ROOT_PASSWORD,
        "database_name": DB_NAME,
    }
    return config


@contextmanager
def running_job_manager(config: dict[str, Any]) -> Iterator[TestClient]:
    with patch("job_manager.service.RabbitMQPublisher"), patch("job_manager.service.RabbitMQConsumer"):
        instance = JobManager(config=config, shutdown_event=Event())
    try:
        with patch("job_manager.main.job_manager", instance):
            yield TestClient(app)
    finally:
        instance.connection.write_engine.dispose()
        instance.connection.engine.dispose()


def post_job(client: TestClient, job: SlurmJobExecutionStatus) -> None:
    response = client.post("/jobs", json=job.model_dump(mode="json", exclude_none=True))
    assert response.status_code == 200, response.text


def read_gate(client: TestClient, child_id: str) -> DagDependencyResponse:
    response = client.get("/dag_dependencies", params={"dependent_job_id": child_id})
    assert response.status_code == 200, response.text
    (gate,) = ListDagDependenciesResponse.model_validate(response.json()).dag_dependencies
    return gate


def test_job_manager_restart_keeps_the_gate_and_releases_the_child(config):
    workflow = f"dag-restart-{uuid.uuid4().hex}"
    parent = SlurmJobExecutionStatus(
        job_id=f"parent-{uuid.uuid4().hex}",
        job_attempt_index=0,
        workflow_id=workflow,
        state=SlurmJobNonFinalStates.RUNNING.value,
    )
    child = SlurmJobExecutionStatus(
        job_id=f"child-{uuid.uuid4().hex}",
        job_attempt_index=0,
        workflow_id=workflow,
        state=SlurmJobNonFinalStates.PENDING.value,
        aps_spec=ApsSlurmJobSpec(
            dag_dependencies=[DagDependencyStep(target=JobReferenceById(id=parent.job_id))],
            dag_action=DagActionEnum.RELEASE,
        ),
    )

    with running_job_manager(config) as client:
        post_job(client, parent)
        post_job(client, child)
        gate_before_restart = read_gate(client, child.job_id)

    with running_job_manager(config) as client:
        gate_after_restart = read_gate(client, child.job_id)
        post_job(client, parent.model_copy(update={"state": SlurmJobFinalStates.COMPLETED.value}))
        released_gate = read_gate(client, child.job_id)
        advice_response = client.get(f"/advice/by-job/{child.job_id}/{child.job_attempt_index}")

    assert gate_before_restart.action_status == DagDependencyActionStatusEnum.NOT_ELIGIBLE.value
    assert gate_before_restart.reason_code == DagDependencyReasonCodeEnum.WAITING_FOR_PARENT_COMPLETION
    assert gate_after_restart == gate_before_restart
    assert released_gate.action_status == DagDependencyActionStatusEnum.SUCCESSFUL.value
    assert advice_response.status_code == 200, advice_response.text
    assert Advice.model_validate(advice_response.json()).advice.state == AdviceState.RELEASED
