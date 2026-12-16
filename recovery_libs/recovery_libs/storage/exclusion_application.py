# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Project observed recovery convergence onto existing attribution rows."""

from typing import Any, cast
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.orm import Session

from recovery_libs.schema.anomaly_isolator.exclusion_application import ExclusionApplicationStatus
from recovery_libs.schema.aps_spec.spec import AttributionMode
from recovery_libs.schema.job_manager.models import (
    AdviceReconciliationDisposition,
    AdviceReconciliationReason,
    AdviceState,
)
from recovery_libs.storage.dataclass import AdviceReconciliationStatusRecord, AdviceRecord
from recovery_libs.storage.node_events import ErrorAttributionType, ExclusionType, NodeEvent


def confirm_exclusions(session: Session, advice: AdviceRecord, status: AdviceReconciliationStatusRecord) -> int:
    """Record eligible FAST exclusion outcomes for the current converged restart.

    The caller owns the transaction and holds the Advice row lock. Non-blocking
    restart convergence requires a separate exclusion outcome and uses the
    diagnosis attached to the recommendation when available. Older Advice uses
    the latest FAST anomaly, with a timestamp fallback for rows without identity.
    """
    if (
        status.observed_generation != advice.generation
        or status.disposition != AdviceReconciliationDisposition.CONVERGED.value
        or advice.advice_state != AdviceState.RESTARTED.value
        or advice.finalized is False
        or not advice.node_exclusions
    ):
        return 0

    attempt_filter = (
        NodeEvent.job_id == advice.job_id,
        NodeEvent.job_attempt_index == advice.attempt_index,
        NodeEvent.error_attribution_type == ErrorAttributionType.FAST,
    )
    outcome = ExclusionApplicationStatus.APPLIED
    fact_anomaly = None
    if advice.attribution_mode == AttributionMode.NON_BLOCKING:
        if status.reason == AdviceReconciliationReason.RESTARTED_WITHOUT_EXCLUSIONS:
            outcome = ExclusionApplicationStatus.NOT_APPLIED
        elif status.reason != AdviceReconciliationReason.DESIRED_STATE_OBSERVED:
            return 0
        fact_anomaly = (advice.fact_attribution or {}).get("anomaly_uuid")

    if fact_anomaly:
        try:
            anomaly_filter = NodeEvent.job_anomaly_id == UUID(str(fact_anomaly))
        except ValueError:
            return 0
    else:
        # Provider observation times may arrive out of order. For older
        # recommendations, use persistence order before filtering node types.
        latest = session.scalars(
            select(NodeEvent).where(*attempt_filter).order_by(NodeEvent.id.desc()).limit(1)
        ).first()
        if latest is None:
            return 0
        anomaly_filter = (
            NodeEvent.job_anomaly_id == latest.job_anomaly_id
            if latest.job_anomaly_id is not None
            else (NodeEvent.job_anomaly_id.is_(None) & (NodeEvent.timestamp == latest.timestamp))
        )
    statement = update(NodeEvent).where(
        *attempt_filter,
        anomaly_filter,
        NodeEvent.node.in_(advice.node_exclusions),
        NodeEvent.exclusion_type.in_((ExclusionType.TEMPORARY, ExclusionType.CONFIRMED)),
    )
    if outcome == ExclusionApplicationStatus.NOT_APPLIED:
        statement = statement.where(NodeEvent.exclusion_applied == ExclusionApplicationStatus.UNKNOWN)
    result = session.execute(statement.values(exclusion_applied=outcome))
    return cast(CursorResult[Any], result).rowcount
