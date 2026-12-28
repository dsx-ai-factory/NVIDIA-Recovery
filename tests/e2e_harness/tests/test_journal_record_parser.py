# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reading the source record journald stored, which the collector smoke test compares with Loki."""

from __future__ import annotations

from e2e_harness.node_journal import JournalRecord, stored_records


def test_stored_record_keeps_journald_message_and_exact_source_time() -> None:
    """Scale the source timestamp to nanoseconds with integer arithmetic."""
    output = '{"__REALTIME_TIMESTAMP":"1797501600123457","MESSAGE":"{\\"msg\\": \\"m\\"}","SYSLOG_IDENTIFIER":"t"}\n'

    (record,) = stored_records(output)

    assert record == JournalRecord(message='{"msg": "m"}', realtime_us=1797501600123457)
    assert record.source_ns == 1797501600123457000
