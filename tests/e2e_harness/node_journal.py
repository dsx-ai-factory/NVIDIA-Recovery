# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Write through a Kubernetes node's own syslog ingress and read back what journald stored.

Collector qualification must exercise the node's real ingestion path, so this never writes to the log backend.
An unprivileged fixture Pod receives exactly two host paths: journald's syslog socket, through which util-linux
`logger` writes as any node daemon would, and the read-only journal directory, from which `journalctl --directory`
reads the stored entry back. It gets no host namespaces, no added capabilities, and no API token. It is for the
owned disposable development cluster, whose Kind nodes keep a volatile journal under /run/log/journal.
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from e2e_harness.kubernetes import OwnedCluster, created_pod, ready_pod

INJECTOR_IMAGE = "kindest/node:v1.35.0@sha256:4613778f3cfcd10e615029370f5786704559103cf27bef934597ba562b269661"
"""The node image deploy/tilt/kubernetes/dev.sh runs, by digest.

It provides util-linux `logger` and the same `journalctl` as the node's journald, so the stored journal format is
always readable. The node's own image is used for these binaries, never the node itself.
"""

JOURNAL_SOCKET = "/run/systemd/journal/dev-log"
"""journald's syslog socket: the ingress behind /dev/log on systemd hosts."""

JOURNAL_DIRECTORY = "/run/log/journal"
"""The volatile journal directory. Hosts with a persistent journal store entries in /var/log/journal instead."""


@dataclass(frozen=True)
class JournalRecord:
    """One journal entry as journald stored it on a node."""

    message: str
    """The entry's exact `MESSAGE` field."""
    realtime_us: int
    """The entry's `__REALTIME_TIMESTAMP`: microseconds since the epoch on the node's clock."""
    hostname: str
    """The entry's `_HOSTNAME`, which journald itself records: the receiving host's name, not the sender's claim."""

    @property
    def source_ns(self) -> int:
        """The source time in nanoseconds, as a collector that keeps journald's timestamp reports it."""
        return self.realtime_us * 1000


def stored_records(output: str) -> list[JournalRecord]:
    """The entries in `journalctl --output=json` output, one JSON object per line.

    journalctl prints a field as a byte array when it is not valid text; such an entry cannot be compared as a
    log line, so it is rejected rather than decoded by guesswork. Timestamps stay integers: microsecond epoch times
    exceed the precision of a float.

    Raises:
        ValueError: If an entry lacks a text `MESSAGE` or `_HOSTNAME`, or an integer `__REALTIME_TIMESTAMP`.
    """
    records = []
    for line in output.splitlines():
        if not line.strip():
            continue
        entry = json.loads(line)
        message, realtime, hostname = entry.get("MESSAGE"), entry.get("__REALTIME_TIMESTAMP"), entry.get("_HOSTNAME")
        if not (isinstance(message, str) and isinstance(hostname, str) and isinstance(realtime, str)) or not (
            realtime.isdigit()
        ):
            raise ValueError(f"journal entry without a text MESSAGE and _HOSTNAME and integer timestamp: {entry!r}")
        records.append(JournalRecord(message=message, realtime_us=int(realtime), hostname=hostname))
    return records


@dataclass(frozen=True)
class JournalInjector:
    """Writes to and reads from one node's journal through an unprivileged fixture Pod on that node."""

    cluster: OwnedCluster
    namespace: str
    pod: str
    node: str
    """The node's Kubernetes name, from the fixture Pod's `spec.nodeName`."""

    def _exec(self, *argv: str) -> str:
        return self.cluster.kubectl("exec", self.pod, "-c", "injector", "--", *argv, namespace=self.namespace).stdout

    def log(self, *, identifier: str, line: str) -> None:
        """Write `line` to journald's syslog socket, as a node daemon would, tagged with `identifier`."""
        self._exec("logger", "--socket", JOURNAL_SOCKET, "--tag", identifier, "--", line)

    def journal(self, *, identifier: str) -> list[JournalRecord]:
        """Every entry the node's journald stored with this syslog identifier."""
        return stored_records(
            self._exec(
                "journalctl",
                "--directory",
                JOURNAL_DIRECTORY,
                "--no-pager",
                "--output=json",
                f"SYSLOG_IDENTIFIER={identifier}",
            )
        )

    def stored(self, *, identifier: str, timeout: float = 30.0) -> JournalRecord:
        """The single entry journald stored for `identifier`, waiting up to `timeout` seconds for it to appear.

        Raises:
            AssertionError: If no entry appears in time, or more than one does, which would make the source
                record ambiguous.
        """
        deadline = time.monotonic() + timeout
        while True:
            records = self.journal(identifier=identifier)
            if len(records) > 1:
                raise AssertionError(f"journald stored {len(records)} entries for {identifier!r}: {records}")
            if records:
                return records[0]
            if time.monotonic() >= deadline:
                raise AssertionError(f"journald on {self.node} stored no entry for {identifier!r}")
            time.sleep(1)


def _injector_pod(name: str, image: str) -> dict[str, Any]:
    """An idle Pod holding only the journal socket and a read-only journal directory from its node.

    It runs as UID 0 only so that the root-owned journal files are readable through their owner bits; every
    capability is dropped, so it cannot override file permissions, and privilege escalation is disabled.
    Both mounts are read-only. Connecting to a Unix socket needs write permission on the socket inode, which a
    read-only mount does not remove: Linux refuses writes on read-only mounts only for regular files, directories,
    and symlinks.
    """
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name},
        "spec": {
            "restartPolicy": "Never",
            "automountServiceAccountToken": False,
            "enableServiceLinks": False,
            "terminationGracePeriodSeconds": 1,
            "securityContext": {"seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [
                {
                    "name": "injector",
                    "image": image,
                    "command": ["sleep", "600"],
                    "securityContext": {
                        "runAsUser": 0,
                        "allowPrivilegeEscalation": False,
                        "readOnlyRootFilesystem": True,
                        "capabilities": {"drop": ["ALL"]},
                    },
                    "volumeMounts": [
                        {"name": "journal-socket", "mountPath": JOURNAL_SOCKET, "readOnly": True},
                        {"name": "journal", "mountPath": JOURNAL_DIRECTORY, "readOnly": True},
                    ],
                }
            ],
            "volumes": [
                {"name": "journal-socket", "hostPath": {"path": JOURNAL_SOCKET, "type": "Socket"}},
                {"name": "journal", "hostPath": {"path": JOURNAL_DIRECTORY, "type": "Directory"}},
            ],
        },
    }


@contextmanager
def journal_injector(
    cluster: OwnedCluster, *, namespace: str, name: str, image: str = INJECTOR_IMAGE
) -> Iterator[JournalInjector]:
    """Start an injector Pod on a schedulable node, yield it, and delete exactly that Pod incarnation on exit.

    The scheduler chooses the node, so it is one where an untolerating DaemonSet collector also runs. `created_pod`
    owns cleanup: deletion is preconditioned on the admitted UID.
    """
    with created_pod(cluster, _injector_pod(name, image), namespace=namespace):
        # A cold node pulls the large node image first. Stay under OwnedCluster.kubectl's 180 s process limit so
        # the wait reports its own timeout rather than being killed.
        pod = ready_pod(cluster, namespace=namespace, name=name, timeout="170s")
        yield JournalInjector(cluster=cluster, namespace=namespace, pod=name, node=pod["spec"]["nodeName"])
