# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright (c) 2026 Yunova Co., Ltd. All rights reserved.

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

    def test_standalone_upgrade_keeps_separate_release(self):
        """A standalone release can already contain the postfix."""
        release = "prod-notifications"
        service = render(f"{release}-notifications", "notifications", "service")
        expected = f"http://{service['metadata']['name']}:8080"
        self.assertEqual(notifications_host(release, "--is-upgrade"), expected)

    def test_literal_host_takes_precedence(self):
        """A separate DNS name does not require a release prefix."""
        for same_release in ("true", "false"):
            url = notifications_host(
                "prod",
                "--is-upgrade",
                "--set",
                f"app.notificationsSameRelease={same_release},app.notificationsHost=audit.ops.svc,"
                "app.notificationsHostPostfix=custom,app.notificationsPort=19080",
            )
            self.assertEqual(url, "http://audit.ops.svc:19080")

    def test_literal_host_dns_boundaries(self):
        """An absolute name can include the DNS root dot after 253 characters."""
        longest = ".".join(["a" * 63] * 3 + ["b" * 61])
        for host in ("Audit.Ops", "audit.ops.svc.cluster.local.", longest, longest + "."):
            with self.subTest(host=host):
                url = notifications_host("prod", "--is-upgrade", "--set-string", f"app.notificationsHost={host}")
                self.assertEqual(url, f"http://{host}:8080")

        for host in ("a" * 64, longest + "b", "a..b", "a..", "http://audit", "audit:8080"):
            with self.subTest(host=host):
                result = subprocess.run(
                    [
                        "helm",
                        "template",
                        "prod",
                        str(CHARTS / "dashboard"),
                        "--set-string",
                        f"app.notificationsHost={host}",
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("notificationsHost", result.stderr)

    def test_umbrella_default_matches_service(self):
        """Avoid duplicating the chart name or exceeding the Service name limit."""
        defaults = yaml.safe_load((CHARTS / "nvidia-recovery" / "values.yaml").read_text())
        same_release = defaults["dashboard"]["app"]["notificationsSameRelease"]
        self.assertIs(same_release, True)
        for release in ("heimdall", "notifications", "notifications-test", "x" * 49, "x" * 50, "x" * 53):
            with self.subTest(release=release):
                service = render(release, "notifications", "service")
                expected = f"http://{service['metadata']['name']}:{service['spec']['ports'][0]['port']}"
                url = notifications_host(release, "--is-upgrade", "--set", "app.notificationsSameRelease=true")
                self.assertEqual(url, expected)

    def test_upgrade_preserves_custom_postfix_and_port(self):
        """Custom postfixes remain literal even when already in the release name."""
        url = notifications_host(
            "audit-test", "--is-upgrade", "--set", "app.notificationsHostPostfix=audit,app.notificationsPort=19080"
        )
        self.assertEqual(url, "http://audit-test-audit:19080")


if __name__ == "__main__":
    unittest.main()
