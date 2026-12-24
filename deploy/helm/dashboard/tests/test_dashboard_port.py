# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright (c) 2026 Yunova Co., Ltd. All rights reserved.

"""Verify the Dashboard listener and Service agree.

Run: uv run --locked python deploy/helm/dashboard/tests/test_dashboard_port.py
"""

import subprocess
import unittest
from pathlib import Path
from urllib.parse import urlsplit

import yaml

CHART = Path(__file__).resolve().parents[1]


class DashboardPortTest(unittest.TestCase):
    """Keep the Next.js listener, Service and internal origin in sync."""

    def test_listener_port(self):
        """Exercise a default install and a custom port on upgrade."""
        for port, args in ((3001, []), (13001, ["--is-upgrade", "--set", "port=13001"])):
            with self.subTest(port=port):
                command = ["helm", "template", "test", str(CHART), "--set", "auth.existingSessionSecret=fixture", *args]
                docs = yaml.safe_load_all(subprocess.check_output(command, text=True))
                resources = {doc["kind"]: doc for doc in docs if doc}
                container = resources["Deployment"]["spec"]["template"]["spec"]["containers"][0]
                service = resources["Service"]["spec"]["ports"][0]
                ports = {p["name"]: p["containerPort"] for p in container["ports"]}
                self.assertEqual(service["port"], port)
                self.assertEqual(ports[service["targetPort"]], port)
                self.assertEqual([e.get("value") for e in container["env"] if e["name"] == "PORT"], [str(port)])

                lines = resources["ConfigMap"]["data"][".env"].splitlines()
                env = dict(line.split("=", 1) for line in lines if "=" in line)
                self.assertEqual(urlsplit(env["NEXTAUTH_URL_INTERNAL"]).port, port)


if __name__ == "__main__":
    unittest.main()
