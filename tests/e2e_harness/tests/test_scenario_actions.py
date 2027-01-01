# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from e2e_harness.actions import staged_files
from recovery_libs.testing.scenario import Run


class CopyFailsStack:
    """Records the commands run on the login pod; copying a file into it fails, as a `kubectl cp` timeout would."""

    def __init__(self) -> None:
        self.commands: list[tuple[str, ...]] = []

    def exec(self, selector: str, *command: str) -> str:
        self.commands.append(command)
        return ""

    def copy(self, selector: str, source: Path, destination: str) -> None:
        raise RuntimeError(f"kubectl cp {source} timed out")


def test_staged_files_removes_its_directory_when_a_copy_fails(tmp_path: Path) -> None:
    """The failed action never returns its run, so the scenario cannot remove the directory on the way out."""

    stack = CopyFailsStack()
    run = Run({}, None, SimpleNamespace(stack=stack))
    stage = staged_files("/home/e2e/staged", tmp_path / "job_output.txt")

    with pytest.raises(RuntimeError, match="timed out"):
        stage(run)

    assert stack.commands == [("mkdir", "-p", "--", "/home/e2e/staged"), ("rm", "-rf", "--", "/home/e2e/staged")]
