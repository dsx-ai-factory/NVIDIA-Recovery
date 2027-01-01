# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright (c) 2026 Yunova Co., Ltd. All rights reserved.

"""Check the Service names exposed by the gateway chart."""

import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parents[1]


def service_names(release, values=None, *, upgrade=False):
    """Render the chart and collect the names clients can use for discovery."""
    command = ["helm", "template", release, str(CHART), "--values", "-"]
    if upgrade:
        command.append("--is-upgrade")
    rendered = subprocess.check_output(command, input=yaml.safe_dump(values or {}), text=True)
    return {doc["metadata"]["name"] for doc in yaml.safe_load_all(rendered) if doc and doc["kind"] == "Service"}


class GatewayServiceNameTest(unittest.TestCase):
    """Keep existing DNS names stable and new internal names valid and distinct."""

    def test_existing_names_are_preserved(self):
        """A rendered name of exactly 63 characters is still valid."""
        for release in ["heimdall", "a" * 42]:
            base = f"{release}-api-gateway"
            self.assertEqual(service_names(release), {base, f"{base}-internal"})

    def test_long_releases_do_not_share_an_internal_service(self):
        """Releases with a common prefix must coexist in the same namespace."""
        internal_names = set()
        for release in ["a" * 43, "b" * 52 + "1", "b" * 52 + "2"]:
            names = service_names(release)
            self.assertEqual(names, service_names(release, upgrade=True))
            public = f"{release}-api-gateway"[:63].rstrip("-")
            self.assertIn(public, names)
            internal = names - {public}
            self.assertEqual(len(internal), 1)
            name = internal.pop()
            self.assertLessEqual(len(name), 63)
            self.assertTrue(name.endswith("-internal"))
            self.assertRegex(name, r"^[a-z]([-a-z0-9]*[a-z0-9])?$")
            self.assertNotIn(name, internal_names)
            internal_names.add(name)

    @unittest.skipUnless(shutil.which("tilt"), "Tilt is needed to evaluate the advisor endpoint")
    def test_tilt_uses_rendered_grpc_service(self):
        """Check both sides of the shortening threshold and a non-default port."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            shutil.copy(CHART.parents[1] / "tilt/gateway.star", root)
            lines = [
                "load('gateway.star', 'advisor_gateway_endpoint')",
                "docker_prune_settings(disable=True)",
            ]
            for length in (42, 43, 53):
                release = "a" * length
                manifest = subprocess.check_output(
                    ["helm", "template", release, str(CHART), "--set", "ports.grpc=19090"], text=True
                )
                docs = [doc for doc in yaml.safe_load_all(manifest) if doc and doc["kind"] == "Service"]
                internal = next(doc for doc in docs if doc["metadata"]["name"].endswith("-internal"))
                filename = f"gateway-{length}.yaml"
                (root / filename).write_text(manifest)
                expected = internal["metadata"]["name"] + ":19090"
                lines.append(f"if advisor_gateway_endpoint(read_file('{filename}')) != '{expected}':")
                lines.append(f"    fail('unexpected endpoint for release length {length}')")
            lines.append("local_resource('check', 'true')")
            (root / "Tiltfile").write_text("\n".join(lines) + "\n")
            subprocess.run(["tilt", "ci", "--port=0", "--timeout=30s"], cwd=root, check=True)

    def test_internal_only_with_fullname_override(self):
        """Toggling the public Service must not rename the internal endpoint."""
        values = {"fullnameOverride": "a" * 63, "externalService": {"enabled": False}}
        internal = service_names("gateway", values)
        self.assertEqual(len(internal), 1)
        self.assertLessEqual(len(next(iter(internal))), 63)
        values["externalService"]["enabled"] = True
        self.assertEqual(service_names("gateway", values), internal | {values["fullnameOverride"]})
