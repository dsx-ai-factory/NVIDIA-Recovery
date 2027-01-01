# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""JobManagerClient sends Job Manager's requests and returns its responses as models."""

from collections.abc import Callable

import httpx
import pytest
from pydantic import BaseModel
from recovery_libs.job_manager_client import JobManagerClient
from recovery_libs.schema.aps_spec.spec import DagActionEnum, DagTriggerConditionEnum, JobReferenceById
from recovery_libs.schema.job_manager.models import (
    Advice,
    AdviceRecommendation,
    AdviceState,
    DagDependencyResponse,
    JobExecutionStatuses,
    ListDagDependenciesResponse,
    SlurmJobExecutionStatus,
)
from recovery_libs.storage.dataclass import DagDependencyActionStatus, SlurmJobNonFinalStates

JOB = SlurmJobExecutionStatus(
    job_id="7", job_attempt_index=1, workflow_id="workflow", state=SlurmJobNonFinalStates.RUNNING
)


def _client(handler: Callable[[httpx.Request], httpx.Response]) -> JobManagerClient:
    return JobManagerClient(httpx.Client(base_url="http://job-manager", transport=httpx.MockTransport(handler)))


def _respond(model: BaseModel) -> httpx.Response:
    """Answer as Job Manager does: the model serialized with its wire names."""
    return httpx.Response(200, json=model.model_dump(mode="json", by_alias=True))


def test_get_job_returns_the_requested_attempt():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/job_status/7"
        assert request.url.params["job_attempt_index"] == "1"
        return _respond(JOB)

    assert _client(handler).jobs.get("7", 1) == JOB


def test_list_jobs_sends_the_filters_and_returns_the_page():
    page = JobExecutionStatuses(item_count=1, statuses=[JOB])

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/jobs"
        assert dict(request.url.params) == {
            "job_id": "7",
            "sort_by": "job_attempt_index:desc",
            "limit": "50",
            "offset": "50",
        }
        return _respond(page)

    assert _client(handler).jobs.list(job_id="7", sort_by="job_attempt_index:desc", limit=50, offset=50) == page


def test_upsert_posts_the_job_and_returns_what_job_manager_stored():
    def handler(request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("POST", "/jobs")
        return _respond(SlurmJobExecutionStatus.model_validate_json(request.content))

    assert _client(handler).jobs.upsert(JOB) == JOB


def test_get_advice_returns_the_attempts_advice():
    advice = Advice(id="advice-1", job_id="7", restart_count=1, advice=AdviceRecommendation(state=AdviceState.RELEASED))

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/advice/by-job/7/1"
        return _respond(advice)

    assert _client(handler).advice.get("7", 1) == advice


def test_list_dag_dependencies_returns_the_page_of_the_childs_gates():
    parent = JobReferenceById(id="parent")
    gate = DagDependencyResponse(
        dependent_job_id="child",
        dependent_job_action=DagActionEnum.RELEASE,
        dependency_job_identifier=parent.id,
        dependency_job_identifier_type=parent.type,
        dependency_trigger_condition=DagTriggerConditionEnum.COMPLETED,
        action_status=DagDependencyActionStatus.NOT_ELIGIBLE,
    )

    page = ListDagDependenciesResponse(item_count=51, dag_dependencies=[gate])

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/dag_dependencies"
        assert dict(request.url.params) == {"dependent_job_id": "child", "limit": "50", "offset": "50"}
        return _respond(page)

    assert _client(handler).dag_dependencies.list("child", limit=50, offset=50) == page


@pytest.mark.parametrize(
    "call",
    [lambda client: client.jobs.get("7"), lambda client: client.advice.get("7", 0)],
    ids=["job", "advice"],
)
def test_missing_record_is_none(call):
    assert call(_client(lambda _: httpx.Response(404))) is None


def test_server_error_raises():
    with pytest.raises(httpx.HTTPStatusError):
        _client(lambda _: httpx.Response(500)).jobs.get("7")
