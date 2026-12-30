# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check the exclusion policy on the FAST attribution path, from the adapter response to the isolator result."""

from datetime import UTC, datetime
from unittest.mock import create_autospec

import pytest
from anomaly_detection_isolator.anomaly_processor import AnomalyProcessor
from anomaly_detection_isolator.attribution_client import AttributionClient
from anomaly_detection_isolator.settings.settings import Settings
from recovery_libs.schema.anomaly_isolator.attribution import AnomalyAttributionResult
from recovery_libs.schema.attribution_interface.enums import ErrorCategory, ResourceKind
from recovery_libs.schema.attribution_interface.response import (
    Attribution,
    ResourceSet,
    WorkloadAttributionResponse,
)
from recovery_libs.schema.event_type import EventType
from recovery_libs.schema.job_manager.models import JobAnomaly, SlurmJobExecutionStatus
from recovery_libs.storage.node_events import ExclusionType

OBSERVED_AT = datetime(2026, 1, 1, tzinfo=UTC)
NODE_ATTRIBUTIONS = {
    "node-79": ("XID-79-GPU_HAS_FALLEN_OFF_THE_BUS", ExclusionType.CONFIRMED),
    "node-149": ("XID-149.37-UNKNOWN_SUBCODE_70-PEER_RESET_EVENT-0", ExclusionType.CONFIRMED),
    "node-45": ("XID-45-PREEMPTIVE_REMOVAL", ExclusionType.TEMPORARY),
    "node-13": ("XID-13-GR_EXCEPTION", ExclusionType.TEMPORARY),
    "node-44": ("XID-44-SOME_EVENT", ExclusionType.NONE),
    "node-150": ("XID-150-INVALID_0", ExclusionType.TEMPORARY),
}


@pytest.fixture
def xid_policy() -> Settings:
    return Settings.model_construct(
        fact_isolated_errors=["XID-79", "XID-149"],
        fact_ambiguous_errors=["XID-13", "XID-45-PREEMPTIVE_REMOVAL"],
        fact_non_isolated_errors=["XID-44-"],
        max_isolated_nodes=len(NODE_ATTRIBUTIONS),
    )


@pytest.fixture
def adapter_response() -> WorkloadAttributionResponse:
    return WorkloadAttributionResponse(
        schema_version="0.1.0",
        service_identifier="attribution-adapter",
        service_version="0.0.0",
        request_id="req-1",
        attributions=[
            Attribution(
                resource_set=ResourceSet(kind=ResourceKind.NODE, value=node),
                error_category=ErrorCategory.HARDWARE,
                symptom=symptom,
                observed_at=OBSERVED_AT,
            )
            for node, (symptom, _) in NODE_ATTRIBUTIONS.items()
        ],
    )


@pytest.fixture
def attribution_client(adapter_response: WorkloadAttributionResponse) -> AttributionClient:
    client = create_autospec(AttributionClient, instance=True)
    client.attribute.return_value = adapter_response
    return client


def node_exclusions(result: AnomalyAttributionResult) -> dict[str, ExclusionType]:
    return {event.node: event.exclusion_type for events in result.node_attributions.values() for event in events}


def test_fast_attribution_applies_the_exclusion_policy_to_each_node(
    xid_policy: Settings, attribution_client: AttributionClient
):
    """Each node in the adapter response gets the exclusion that the policy sets for its Xid."""
    job_status = SlurmJobExecutionStatus(
        job_id="12345",
        workflow_id="workflow",
        job_attempt_index=0,
        allocated_node_list=list(NODE_ATTRIBUTIONS),
    )
    anomaly = JobAnomaly(timestamp=OBSERVED_AT, anomaly_type=EventType.CRASH)

    result, _ = AnomalyProcessor(xid_policy, attribution_client=attribution_client).process_anomaly_with_fast_signals(
        anomaly, job_status, run_checkers=False
    )

    assert node_exclusions(result) == {node: expected for node, (_, expected) in NODE_ATTRIBUTIONS.items()}
