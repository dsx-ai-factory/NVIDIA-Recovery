# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Checkpoint completion markers select save workflows, unlike pending work."""

import json
from pathlib import Path

import pytest
import yaml
from watcher.lib.utils.data import find_matching_regex_workflows
from watcher.models.config import RuleConfig

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("rule_source", ["packaged", "helm", "fixture"])
@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("Async distributed checkpoint finalized: /checkpoints/model.ckpt-35201", True),
        ("Async distributed checkpoint finalized: /checkpoints/epoch/model.ckpt-1", True),
        ("Done saving distributed checkpoint to /checkpoints/model.ckpt-1600 in 3.49 seconds.", True),
        ("Async distributed checkpoint scheduled: /checkpoints/model.ckpt-35201", False),
        ("Async checkpoint /checkpoints/model.ckpt-35201 published 16 step(s) after it was scheduled.", False),
        ("Resuming from checkpoint folder: /checkpoints/model.ckpt-33601", False),
        ("Removed old model /checkpoints/model.ckpt-25601; newest model is /checkpoints/model.ckpt-35201!", False),
    ],
)
def test_checkpoint_save_marker_selection(get_watcher_config, rule_source, message, expected):
    """Real shipped regex rules recognize finalized saves, not scheduling, loads, or pruning."""
    if rule_source == "packaged":
        rules = yaml.safe_load((ROOT / "watcher/watcher/rules/default.yaml").read_text())
    elif rule_source == "helm":
        values = yaml.safe_load((ROOT / "deploy/helm/watcher/values.yaml").read_text())
        rules = [{"name": "helm", "workflow": values["config"]["anomaly_workflow_definitions"]}]
    else:
        rules = yaml.safe_load((ROOT / "watcher/tests/fixtures/watcher_config.yaml").read_text())["rules"]
    get_watcher_config.rules = [RuleConfig.from_json(rule) for rule in rules]
    line = "2026-01-01 12:19:20,858 [RANK=0,HOSTNAME=train-node] [INFO] auto.torch.train.checkpoint: " + message

    for event in (line, json.dumps({"message": line})):
        matches = find_matching_regex_workflows(get_watcher_config, event)
        assert sum(match["name"] == "chkpt_save" for match in matches) == int(expected)
