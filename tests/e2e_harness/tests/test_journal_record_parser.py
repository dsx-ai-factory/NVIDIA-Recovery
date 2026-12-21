# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reading the source record journald stored, which the collector smoke test compares with Loki."""

from __future__ import annotations

import pytest
from e2e_harness.node_journal import JournalRecord, stored_records


def test_stored_record_keeps_journald_message_host_and_exact_microsecond_time() -> None:
    """A December 2026 source time at microsecond precision survives as an exact nanosecond integer.

    Such times exceed a float's 53-bit precision, so a float conversion would move the expected Loki timestamp.
    """
    output = (
        '{"__REALTIME_TIMESTAMP":"1797501600123457","MESSAGE":"{\\"msg\\": \\"m\\"}",'
        '"_HOSTNAME":"worker-1","SYSLOG_IDENTIFIER":"t"}\n'
    )

    (record,) = stored_records(output)

    assert record == JournalRecord(message='{"msg": "m"}', realtime_us=1797501600123457, hostname="worker-1")
    assert record.source_ns == 1797501600123457000


def test_stored_record_rejects_a_message_journald_kept_as_bytes() -> None:
    """journalctl prints non-text messages as byte arrays; they are reported, not compared as some guessed text."""
    output = '{"__REALTIME_TIMESTAMP":"1797501600123457","MESSAGE":[104,105,255],"_HOSTNAME":"worker-1"}\n'

    with pytest.raises(ValueError, match="text MESSAGE"):
        stored_records(output)


def test_stored_record_rejects_an_entry_without_the_receiving_host() -> None:
    """Without journald's `_HOSTNAME`, the entry's node cannot be checked against the node that received it."""
    output = '{"__REALTIME_TIMESTAMP":"1797501600123457","MESSAGE":"m"}\n'

    with pytest.raises(ValueError, match="_HOSTNAME"):
        stored_records(output)
