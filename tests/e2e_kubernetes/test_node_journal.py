# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify the reference collector against a real node journal entry and Loki's query API."""

import json
import os
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from e2e_harness.kubernetes import OwnedCluster
from e2e_harness.node_journal import INJECTOR_IMAGE, JournalRecord, journal_injector
from e2e_harness.recovery_client import LogsApi
from recovery_libs.testing.scenario import Evidence

NAMESPACE = os.environ.get("LAUNCHER_KUBERNETES_JOBSET_NAMESPACE", "recovery-dev")
IMAGE = os.environ.get("KUBERNETES_JOURNAL_INJECTOR_IMAGE", INJECTOR_IMAGE)
CLUSTER = os.environ.get("KUBERNETES_DEV_CLUSTER", "nvr-kubernetes-dev")
"""The profile labels node streams with its owned cluster's name, as deploy/tilt/kubernetes/install-pod-logs.sh does."""

SYSTEM_LABELS = {"cluster", "component", "node_name", "unit", "syslog_identifier", "facility", "level"}
"""Every stream label ADR 0006 permits on system logs; workload and attempt identity are forbidden."""

LOKI_FIELDS = {"service_name", "detected_level"}
"""Fields Loki itself adds at ingestion and returns with the stream (`discover_service_name` and
`discover_log_levels`). They are the backend's, not the collector's, so only their names are allowed."""


def in_loki(
    logs: LogsApi, *, node: str, marker: str, spoof: str, record: JournalRecord
) -> tuple[Evidence, list[dict[str, Any]]]:
    """Loki holds journald's exact message at journald's exact time, only under the node's system identity.

    `spoof` is the run's unique identity value written into the message; it must occur in no returned label value,
    including Loki's own fields, so the body cannot have supplied any identity.

    The query covers the source time's whole second. The raw response is compared because `decode_log_response`
    keeps only microseconds of a Loki timestamp. Also returns each matching Loki entry, as returned, with its stream
    labels.
    """
    required = {"cluster": CLUSTER, "component": "journal", "node_name": node}
    second = datetime.fromtimestamp(record.source_ns // 10**9, UTC)
    response = logs.query(
        labels=required,
        contains=marker,
        start=second.strftime("%Y-%m-%dT%H:%M:%SZ"),
        end=(second + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    ).json()
    matches = [
        {"timestamp_ns": entry[0], "line": entry[1], "stream": stream["stream"]}
        for stream in response["data"]["result"]
        for entry in stream["values"]
        if entry[:2] == [str(record.source_ns), record.message]
    ]
    streams = [match["stream"] for match in matches]
    held = bool(streams) and all(
        {key: labels.get(key) for key in required} == required
        and set(labels) <= SYSTEM_LABELS | LOKI_FIELDS
        and not any(spoof in value for value in labels.values())
        for labels in streams
    )
    evidence = Evidence(
        held,
        f"Loki streams with the journal entry at {record.source_ns} ns: {streams}; "
        f"expected {required}, no labels outside {sorted(SYSTEM_LABELS | LOKI_FIELDS)}, and {spoof!r} in no label",
    )
    return evidence, matches


def record_evidence(
    properties: list[tuple[str, object]], node: str, record: JournalRecord, matches: list[dict[str, Any]]
) -> None:
    """Keep the source record and the matching Loki entries as test properties and in captured output.

    Test properties reach the JUnit report, as scenario stages do. A reviewer can then confirm a passing run's exact
    source time, node identity, and labels without rerunning it.
    """
    evidence = {
        "node": node,
        "journal_hostname": record.hostname,
        "journal_message": record.message,
        "journal_realtime_timestamp_us": record.realtime_us,
        "expected_source_ns": record.source_ns,
        "loki_ns_equals_realtime_us_times_1000": all(
            int(match["timestamp_ns"]) == record.realtime_us * 1000 for match in matches
        ),
        "loki_entries": matches,
    }
    for key, value in evidence.items():
        properties.append(
            (f"journal evidence {key}", json.dumps(value, sort_keys=True) if key == "loki_entries" else value)
        )
    print(f"node journal evidence: {json.dumps(evidence, sort_keys=True)}")


def test_node_journal_entry_reaches_loki(
    owned_cluster: OwnedCluster, collected_logs: LogsApi, request: pytest.FixtureRequest
) -> None:
    """Collect a node's journal entry through its own syslog ingress, keeping journald's message, time, and node.

    The body carries conflicting identity fields; none may become a label. A passing run records its evidence.
    """
    run = uuid4()
    identifier = f"nvr-journal-smoke-{run}"
    marker = f"journal-smoke-{run}"
    spoof = f"spoofed-{run}"
    line = json.dumps({"msg": marker, "job_id": spoof, "slurm_job_attempt": spoof, "node_name": spoof})
    with journal_injector(owned_cluster, namespace=NAMESPACE, name=f"journal-smoke-{run}", image=IMAGE) as node:
        node.log(identifier=identifier, line=line)
        record = node.stored(identifier=identifier)
        assert record.message == line, f"journald stored {record.message!r}, not the written line {line!r}"
        # Kind-specific: a Kind node's hostname is its Kubernetes node name. Elsewhere _HOSTNAME may differ from
        # spec.nodeName, and node_name must come from a validated mapping instead.
        assert record.hostname == node.node, f"journald on {node.node} recorded _HOSTNAME {record.hostname!r}"
        deadline = time.monotonic() + 60
        while True:
            evidence, matches = in_loki(collected_logs, node=node.node, marker=marker, spoof=spoof, record=record)
            if evidence.observed:
                record_evidence(request.node.user_properties, node.node, record, matches)
                return
            if time.monotonic() >= deadline:
                raise AssertionError(evidence.summary)
            time.sleep(1)
