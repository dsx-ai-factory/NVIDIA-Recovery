# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check that Job Manager's rendered Kubernetes attribution setting defaults on and honors an explicit opt-out.

Run: uv run --locked python deploy/helm/job-manager/tests/test_kubernetes_settings.py
"""

import unittest

from test_notifications import service_config

SETTING = "adi_kubernetes_rank_estimate_enabled"


class KubernetesSettingsTest(unittest.TestCase):
    """Kubernetes attribution defaults on, restart Advice defaults off, and an explicit false survives rendering."""

    def test_defaults(self):
        config = service_config()
        self.assertIs(config[SETTING], True)
        self.assertIs(config["kubernetes_discovery_restart_advice_enabled"], False)

    def test_explicit_false_renders_false(self):
        """`| default true` would render an explicit false as true."""
        self.assertIs(service_config(**{f"service_config.{SETTING}": False})[SETTING], False)


if __name__ == "__main__":
    unittest.main()
