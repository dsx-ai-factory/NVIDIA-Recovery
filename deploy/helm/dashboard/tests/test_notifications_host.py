# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check the Dashboard's Notifications URL against the rendered Service.

Run: uv run --locked python deploy/helm/dashboard/tests/test_notifications_host.py
"""

import subprocess
import unittest
from pathlib import Path

import yaml

CHARTS = Path(__file__).resolve().parents[2]


def render(release, chart, template, *args):
    """Render a single chart resource with its normal schema validation."""
    command = ["helm", "template", release, str(CHARTS / chart), "--show-only", f"templates/{template}.yaml", *args]
    return yaml.safe_load(subprocess.check_output(command, text=True))


def notifications_host(release, *args):
    """Read the URL consumed by the Dashboard from its mounted environment."""
    config = render(release, "dashboard", "configmap", "--set", "auth.existingSessionSecret=test-session", *args)
    env = dict(line.split("=", 1) for line in config["data"][".env"].splitlines() if "=" in line)
    return env["NOTIFICATIONS_HOST"]


class NotificationsHostTest(unittest.TestCase):
    """Exercise same-release discovery and the existing custom postfix contract."""

    def test_default_matches_service(self):
        """Avoid duplicating the chart name or exceeding the Service name limit."""
        for release in ("heimdall", "notifications", "notifications-test", "x" * 49, "x" * 50, "x" * 53):
            with self.subTest(release=release):
                service = render(release, "notifications", "service")
                expected = f"http://{service['metadata']['name']}:{service['spec']['ports'][0]['port']}"
                self.assertEqual(notifications_host(release), expected)

    def test_upgrade_preserves_custom_postfix_and_port(self):
        """Custom postfixes remain literal even when already in the release name."""
        url = notifications_host(
            "audit-test", "--is-upgrade", "--set", "app.notificationsHostPostfix=audit,app.notificationsPort=19080"
        )
        self.assertEqual(url, "http://audit-test-audit:19080")


if __name__ == "__main__":
    unittest.main()
