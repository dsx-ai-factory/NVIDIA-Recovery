# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright (c) 2026 Yunova Co., Ltd. All rights reserved.

"""Check Job Manager's HTTP listener and its Dashboard client."""

import subprocess
import unittest
from pathlib import Path

import yaml

CHARTS = Path(__file__).resolve().parents[2]


class JobManagerPortTest(unittest.TestCase):
    """Validate the service configuration and the Dashboard's production URL."""

    def test_custom_listener_port(self):
        """The listener must move with the Service and both probes."""
        command = ["helm", "template", "test", str(CHARTS / "job-manager"), "--set", "port=18080"]
        resources = list(yaml.safe_load_all(subprocess.check_output(command, text=True)))
        config = next(r for r in resources if "job_manager_config.yaml" in r.get("data", {}))
        port = yaml.safe_load(config["data"]["job_manager_config.yaml"])["service"]["http"]["port"]
        self.assertEqual(port, 18080)
        service = next(r for r in resources if r["kind"] == "Service")
        http = next(p for p in service["spec"]["ports"] if p["name"] == "http")
        deployment = next(r for r in resources if r["kind"] == "Deployment")
        containers = deployment["spec"]["template"]["spec"]["containers"]
        container = next(c for c in containers if c["name"] == "job-manager")
        ports = {p["name"]: p["containerPort"] for p in container["ports"]}
        self.assertEqual(http["port"], port)
        self.assertEqual(ports["job-manager"], port)
        self.assertEqual(ports.get(http["targetPort"], http["targetPort"]), port)
        for probe in ("readinessProbe", "livenessProbe"):
            target = container[probe]["httpGet"]["port"]
            self.assertEqual(ports.get(target, target), port)

    def test_dashboard_url(self):
        """Existing installs keep the default and can opt into a new port."""
        for overrides, port in [([], 8080), (["--set", "app.jobManagerPort=18080"], 18080)]:
            with self.subTest(port=port):
                command = [
                    "helm",
                    "template",
                    "test",
                    str(CHARTS / "dashboard"),
                    "--show-only",
                    "templates/configmap.yaml",
                ]
                config = yaml.safe_load(subprocess.check_output(command + overrides, text=True))
                env = dict(line.split("=", 1) for line in config["data"][".env"].splitlines() if "=" in line)
                self.assertEqual(env["JOB_MANAGER_HOST"], f"http://job-manager:{port}")


if __name__ == "__main__":
    unittest.main()
