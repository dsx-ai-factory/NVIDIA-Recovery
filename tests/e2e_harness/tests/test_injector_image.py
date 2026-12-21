# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""The journal injector reads the node's journal with the node image's own journalctl."""

from __future__ import annotations

import re

from e2e_harness.kubernetes import REPOSITORY
from e2e_harness.node_journal import INJECTOR_IMAGE


def test_injector_image_is_the_kind_node_image_dev_sh_creates() -> None:
    """A Kind upgrade in dev.sh must move the injector too, or an older journalctl may misread the node's journal."""
    dev_sh = (REPOSITORY / "deploy" / "tilt" / "kubernetes" / "dev.sh").read_text()

    (tag,) = re.findall(r"--image\s+kindest/node:(v\d+\.\d+\.\d+)\b", dev_sh)

    assert re.fullmatch(rf"kindest/node:{re.escape(tag)}@sha256:[0-9a-f]{{64}}", INJECTOR_IMAGE), INJECTOR_IMAGE
