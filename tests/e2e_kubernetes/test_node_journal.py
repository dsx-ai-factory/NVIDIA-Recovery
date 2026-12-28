# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Verify the reference collector against a real node journal entry and Loki's query API."""

import json
import os
import time
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from e2e_harness.kubernetes import OwnedCluster
from e2e_harness.node_journal import JournalRecord, journal_injector
from e2e_harness.recovery_client import LogsApi
from recovery_libs.testing.scenario import Evidence

NAMESPACE = os.environ.get("LAUNCHER_KUBERNETES_JOBSET_NAMESPACE", "recovery-dev")
CLUSTER = os.environ.get("KUBERNETES_DEV_CLUSTER", "nvr-kubernetes-dev")
"""The profile labels node streams with its owned cluster's name, as deploy/tilt/kubernetes/install-pod-logs.sh does."""

SYSTEM_LABELS = {"cluster", "component", "node_name", "unit", "syslog_identifier", "facility", "level"}
"""Every stream label ADR 0006 permits on system logs; workload and attempt identity are forbidden."""

LOKI_FIELDS = {"service_name", "detected_level"}
"""Fields Loki itself adds at ingestion and returns with the stream (`discover_service_name` and
`discover_log_levels`). They are the backend's, not the collector's, so only their names are allowed."""


def in_loki(logs: LogsApi, *, node: str, marker: str, spoof: str, record: JournalRecord) -> Evidence:
    """Loki holds journald's exact message at journald's exact time, only under the node's system identity.

    `spoof` is the run's unique identity value written into the message; it must occur in no returned label value,
    including Loki's own fields, so the body cannot have supplied any identity.

    The query covers the source time's whole second. The raw response is compared because `decode_log_response`
    keeps only microseconds of a Loki timestamp.
    """
    required = {"cluster": CLUSTER, "component": "journal", "node_name": node}
    second = datetime.fromtimestamp(record.source_ns // 10**9, UTC)
    response = logs.query(
        labels=required,
        contains=marker,
        start=second.strftime("%Y-%m-%dT%H:%M:%SZ"),
        end=(second + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    ).json()
    streams = [
        stream["stream"]
        for stream in response["data"]["result"]
        if any(entry[:2] == [str(record.source_ns), record.message] for entry in stream["values"])
    ]
    held = bool(streams) and all(
        {key: labels.get(key) for key in required} == required
        and set(labels) <= SYSTEM_LABELS | LOKI_FIELDS
        and not any(spoof in value for value in labels.values())
        for labels in streams
    )
    return Evidence(
        held,
        f"Loki streams with the journal entry at {record.source_ns} ns: {streams}; "
        f"expected {required}, no labels outside {sorted(SYSTEM_LABELS | LOKI_FIELDS)}, and {spoof!r} in no label",
    )


def test_node_journal_entry_reaches_loki(owned_cluster: OwnedCluster, collected_logs: LogsApi) -> None:
    """Collect a node's journal entry through its own syslog ingress, keeping journald's message, time, and node.

    The body carries conflicting identity fields; none may become a label.
    """
    image = os.environ.get("KUBERNETES_JOURNAL_INJECTOR_IMAGE")
    if not image:
        pytest.fail("KUBERNETES_JOURNAL_INJECTOR_IMAGE is required; run through deploy/tilt/kubernetes/dev.sh test")
    run = uuid4()
    identifier = f"nvr-journal-smoke-{run}"
    marker = f"journal-smoke-{run}"
    spoof = f"spoofed-{run}"
    line = json.dumps({"msg": marker, "job_id": spoof, "slurm_job_attempt": spoof, "node_name": spoof})
    with journal_injector(owned_cluster, namespace=NAMESPACE, name=f"journal-smoke-{run}", image=image) as node:
        node.log(identifier=identifier, line=line)
        record = node.stored(identifier=identifier)
        assert record.message == line, f"journald stored {record.message!r}, not the written line {line!r}"
        deadline = time.monotonic() + 60
        while True:
            evidence = in_loki(collected_logs, node=node.node, marker=marker, spoof=spoof, record=record)
            if evidence.observed:
                return
            if time.monotonic() >= deadline:
                raise AssertionError(evidence.summary)
            time.sleep(1)
