# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright (c) 2026 Yunova Co., Ltd. All rights reserved.

"""Check the Notifications listener against the HTTP port probed by Kubernetes."""

import subprocess
import tomllib
import unittest
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parents[1]


class NotificationsPortTest(unittest.TestCase):
    """Resolve the named HTTP port used by the Service and both probes."""

    def test_custom_listener_port(self):
        """The mounted settings must direct the application to the new port."""
        command = ["helm", "template", "test", str(CHART), "--set", "port=18081"]
        resources = list(yaml.safe_load_all(subprocess.check_output(command, text=True)))
        config = next(r for r in resources if "settings.toml" in r.get("data", {}))
        port = tomllib.loads(config["data"]["settings.toml"]).get("HTTP_PORT")
        self.assertEqual(port, 18081)
        service = next(r for r in resources if r["kind"] == "Service")
        http = next(p for p in service["spec"]["ports"] if p["name"] == "http")
        deployment = next(r for r in resources if r["kind"] == "Deployment")
        containers = deployment["spec"]["template"]["spec"]["containers"]
        container = next(c for c in containers if c["name"] == "notifications")
        ports = {p["name"]: p["containerPort"] for p in container["ports"]}
        self.assertEqual(ports[http["targetPort"]], port)
        for probe in ("livenessProbe", "readinessProbe"):
            self.assertEqual(ports[container[probe]["httpGet"]["port"]], port)


if __name__ == "__main__":
    unittest.main()
