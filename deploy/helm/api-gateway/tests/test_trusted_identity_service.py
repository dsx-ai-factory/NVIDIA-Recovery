# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Reject unreachable public Service targets while allowing same-Pod proxies.

Run: python deploy/helm/api-gateway/tests/test_trusted_identity_service.py
Requires Helm on PATH and PyYAML.
"""

import subprocess
import unittest
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parents[1]


def render(values):
    """Render the actual chart with overrides supplied through stdin."""
    return subprocess.run(
        ["helm", "template", "gateway-test", str(CHART), "--values", "-"],
        input=yaml.safe_dump(values),
        text=True,
        capture_output=True,
        check=False,
    )


class TrustedIdentityServiceTest(unittest.TestCase):
    """Exercise Service reachability checks with defaults and explicit targets."""

    def test_loopback_targets_are_rejected(self):
        """Neither Service protocol may resolve to either loopback listener."""
        for rest, grpc in [(8080, 9090), (18080, 19090)]:
            for protocol in ["rest", "grpc"]:
                for target in [None, "", "rest", "grpc", rest, grpc]:
                    with self.subTest(ports=(rest, grpc), protocol=protocol, target=target):
                        targets = {"rest": "proxy-http", "grpc": "proxy-grpc"}
                        if target is None:
                            del targets[protocol]
                        else:
                            targets[protocol] = target
                        result = render(
                            {
                                "auth": {"trustHeaderBasedIdentity": True},
                                "ports": {"rest": rest, "grpc": grpc},
                                "externalService": {"enabled": True, "targetPorts": targets},
                            }
                        )
                        self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_distinct_proxy_targets_are_preserved(self):
        """Public Service ports stay stable while targets reach proxy listeners."""
        for targets in [{"rest": 4180, "grpc": 4181}, {"rest": "proxy-http", "grpc": "proxy-grpc"}]:
            with self.subTest(targets=targets):
                result = render(
                    {
                        "auth": {"trustHeaderBasedIdentity": True},
                        "externalService": {"targetPorts": targets},
                    }
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                resources = list(yaml.safe_load_all(result.stdout))
                service = next(
                    r
                    for r in resources
                    if r and r["kind"] == "Service" and not r["metadata"]["name"].endswith("-internal")
                )
                self.assertEqual(
                    {p["name"]: (p["port"], p["targetPort"]) for p in service["spec"]["ports"]},
                    {"rest": (8080, targets["rest"]), "grpc": (9090, targets["grpc"])},
                )

    def test_default_targets_allowed_without_trust_or_public_service(self):
        """Ordinary deployments and externally managed Services remain valid."""
        for trust, enabled in [(False, True), (True, False)]:
            with self.subTest(trust=trust, enabled=enabled):
                result = render(
                    {
                        "auth": {"trustHeaderBasedIdentity": trust},
                        "externalService": {"enabled": enabled},
                    }
                )
                self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
