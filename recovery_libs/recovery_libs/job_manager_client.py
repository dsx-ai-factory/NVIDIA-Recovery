# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""A typed client for Job Manager's HTTP API, grouped by the resources the API serves.

The client takes an ``httpx.Client`` so the caller owns its base URL, timeouts, and lifetime. A service passes
``httpx.Client(base_url=...)``; a test passes FastAPI's ``TestClient``, which is an ``httpx.Client``, to reach the
application in process.
"""

import httpx

from recovery_libs.schema.job_manager.models import (
    Advice,
    JobExecutionStatuses,
    ListDagDependenciesResponse,
    SlurmJobExecutionStatus,
)


class JobsResource:
    """Job attempt records."""

    def __init__(self, http: httpx.Client) -> None:
        self._http = http

    def get(self, job_id: str, attempt_index: int | None = None) -> SlurmJobExecutionStatus | None:
        """Return a job attempt's record, the latest attempt when no index is given, or None when there is none."""
        params = {} if attempt_index is None else {"job_attempt_index": attempt_index}
        response = self._http.get(f"/job_status/{job_id}", params=params)
        if response.status_code == httpx.codes.NOT_FOUND:
            return None
        response.raise_for_status()
        return SlurmJobExecutionStatus.model_validate(response.json())

    def list(
        self,
        *,
        job_id: str | None = None,
        job_group_id: str | None = None,
        sort_by: str | None = None,
        limit: int | None = None,
        offset: int | None = None,
    ) -> JobExecutionStatuses:
        """Return one page of job attempt records matching the filters."""
        params = {
            name: value
            for name, value in {
                "job_id": job_id,
                "job_group_id": job_group_id,
                "sort_by": sort_by,
                "limit": limit,
                "offset": offset,
            }.items()
            if value is not None
        }
        response = self._http.get("/jobs", params=params)
        response.raise_for_status()
        return JobExecutionStatuses.model_validate(response.json())

    def upsert(self, job: SlurmJobExecutionStatus) -> SlurmJobExecutionStatus:
        """Create or update a job attempt's record and return it as Job Manager stored it."""
        response = self._http.post("/jobs", json=job.model_dump(mode="json", exclude_none=True))
        response.raise_for_status()
        return SlurmJobExecutionStatus.model_validate(response.json())


class AdviceResource:
    """Job Manager's recovery Advice for job attempts."""

    def __init__(self, http: httpx.Client) -> None:
        self._http = http

    def get(self, job_id: str, attempt_index: int) -> Advice | None:
        """Return a job attempt's Advice, or None when Job Manager has none."""
        response = self._http.get(f"/advice/by-job/{job_id}/{attempt_index}")
        if response.status_code == httpx.codes.NOT_FOUND:
            return None
        response.raise_for_status()
        return Advice.model_validate(response.json())


class DagDependenciesResource:
    """The dependency gates that hold DAG child jobs."""

    def __init__(self, http: httpx.Client) -> None:
        self._http = http

    def list(
        self, dependent_job_id: str, *, limit: int | None = None, offset: int | None = None
    ) -> ListDagDependenciesResponse:
        """Return one page of the dependency gates a child job waits on."""
        params = {
            name: value
            for name, value in {"dependent_job_id": dependent_job_id, "limit": limit, "offset": offset}.items()
            if value is not None
        }
        response = self._http.get("/dag_dependencies", params=params)
        response.raise_for_status()
        return ListDagDependenciesResponse.model_validate(response.json())


class JobManagerClient:
    """Job Manager's HTTP API, in the public models it accepts and returns.

    Attributes:
        jobs: Job attempt records.
        advice: Recovery Advice for job attempts.
        dag_dependencies: Dependency gates of DAG child jobs.
    """

    def __init__(self, http: httpx.Client) -> None:
        self.jobs = JobsResource(http)
        self.advice = AdviceResource(http)
        self.dag_dependencies = DagDependenciesResource(http)
