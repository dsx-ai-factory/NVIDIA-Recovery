# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Exercise staged restart persistence through MySQL and its applied migrations."""

import uuid
from datetime import UTC, datetime

import pytest
from recovery_libs.schema.job_manager.models import AdviceReconciliationDisposition, AdviceReconciliationReason
from recovery_libs.storage.dataclass import AdviceReconciliationStatusRecord, AdviceRecord, SlurmJobExecutionRecord


@pytest.mark.parametrize("report_before_finalization", [True, False])
@pytest.mark.parametrize("placement_edit", [False, True])
def test_provisional_abandonment_fences_requeue_in_finalized_revision(
    storage, report_before_finalization, placement_edit
):
    """Finalized Advice inherits source expiry even when a placement edit intervenes."""
    now = datetime.now(UTC)
    job_id = f"blocked-restart-{uuid.uuid4().hex[:12]}"
    job = SlurmJobExecutionRecord(job_id=job_id, job_attempt_index=0, workflow_id="qualification", last_updated_at=now)
    storage.upsert_job_record(job)
    advice_fields = {
        "heimdall_id": job.heimdall_job_id,
        "visible": True,
        "job_id": job_id,
        "attempt_index": 0,
        "advice_state": "Restarted",
        "created_at": now,
        "updated_at": now,
    }

    initial = storage.upsert_advice(AdviceRecord(**advice_fields, finalized=False)).inserted_record
    assert initial.generation == 1
    assert initial.finalized is False
    abandoned = AdviceReconciliationStatusRecord(
        advice_id=initial.heimdall_id,
        observed_generation=1,
        disposition=AdviceReconciliationDisposition.ABANDONED.value,
        reason=AdviceReconciliationReason.ADVICE_EXPIRED.value,
        observed_at=now,
        transitioned_at=now,
    )
    if report_before_finalization:
        storage.upsert_advice_reconciliation_status(abandoned)

    expected_exclusions = ["node-1"] if placement_edit else None
    if placement_edit:
        edited = storage.upsert_advice(
            AdviceRecord(**advice_fields, node_exclusions=expected_exclusions)
        ).inserted_record
        assert edited.generation == 2
        assert edited.finalized is False

    storage.upsert_advice(AdviceRecord(**advice_fields), finalize_restart=True)
    if not report_before_finalization:
        storage.upsert_advice_reconciliation_status(abandoned)
    finalized = storage.upsert_advice(AdviceRecord(**advice_fields, finalized=False)).inserted_record

    expected_generation = 3 if placement_edit else 2
    assert finalized.generation == expected_generation
    assert finalized.finalized is True
    assert finalized.node_exclusions == expected_exclusions
    observed = {
        status.observed_generation: (status.disposition, status.reason) for status in finalized.reconciliation_statuses
    }
    assert observed == {
        1: ("ABANDONED", "ADVICE_EXPIRED"),
        expected_generation: ("PENDING", "ADVICE_EXPIRED"),
    }


def test_failed_source_rescue_finds_requeued_attempt_with_unfinalized_advice(storage):
    """The FAST rescue scan still finds the failed source after accounting reports REQUEUED."""
    now = datetime.now(UTC)
    job_id = f"rescued-restart-{uuid.uuid4().hex[:12]}"
    job = SlurmJobExecutionRecord(
        job_id=job_id, job_attempt_index=0, workflow_id="qualification", state="REQUEUED", last_updated_at=now
    )
    storage.upsert_job_record(job)
    advice_fields = {
        "heimdall_id": job.heimdall_job_id,
        "visible": True,
        "job_id": job_id,
        "attempt_index": 0,
        "advice_state": "Restarted",
        "scheduler_metadata": {"scheduler": "slurm", "slurm_state": "FAILED"},
        "created_at": now,
        "updated_at": now,
    }
    storage.upsert_advice(AdviceRecord(**advice_fields, finalized=False))
    scan = {"job_id": job_id, "states": ["FAILED"], "include_unfinalized_failed_restarts": True}
    rows, count = storage.read_job_records(**scan)
    assert count == 1
    assert [(row.job_id, row.job_attempt_index) for row in rows] == [(job_id, 0)]

    storage.upsert_advice(AdviceRecord(**advice_fields), finalize_restart=True)
    assert storage.read_job_records(**scan) == ([], 0)
