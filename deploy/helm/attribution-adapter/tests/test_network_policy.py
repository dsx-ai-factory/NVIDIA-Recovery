# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check who may reach the Attribution adapter.

Run: uv run --locked python deploy/helm/attribution-adapter/tests/test_network_policy.py
"""

import subprocess
import unittest
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parents[1]
PROVIDER_VALUES = CHART.parent / "scripts/fixtures/attribution-provider-values.yaml"
SCRAPER = {"podSelector": {"matchLabels": {"app.kubernetes.io/name": "prometheus"}}}


def ingress_rules(network_policy):
    """Render the chart with distinct ports and return its NetworkPolicy ingress rules."""
    values = {"port": 8000, "metrics_port": 9100, "networkPolicy": network_policy}
    result = subprocess.run(
        ["helm", "template", "test", str(CHART), "--values", str(PROVIDER_VALUES), "--values", "-"],
        input=yaml.safe_dump(values),
        capture_output=True,
        text=True,
        check=True,
    )
    policy = next(item for item in yaml.safe_load_all(result.stdout) if item and item["kind"] == "NetworkPolicy")
    return policy["spec"]["ingress"]


def ports(rules):
    """List the ports opened by a set of rules."""
    return [port["port"] for rule in rules for port in rule["ports"]]


class NetworkPolicyTest(unittest.TestCase):
    """Keep the HTTP API private whatever access operators give to metrics."""

    def test_default_opens_only_metrics_to_the_cluster(self):
        """A default install can be scraped, and the HTTP API keeps its single caller."""
        rules = ingress_rules({})
        cluster = {"namespaceSelector": {}}
        self.assertEqual(ports(rule for rule in rules if cluster in rule["from"]), [9100])
        self.assertEqual(ports(rule for rule in rules if cluster not in rule["from"]), [8000])

    def test_named_scraper_replaces_cluster_access(self):
        """Naming a scraper leaves the metrics port open to that scraper alone."""
        rules = ingress_rules({"metrics": {"from": [SCRAPER]}})
        self.assertEqual([rule["from"] for rule in rules if 9100 in ports([rule])], [[SCRAPER]])
        self.assertEqual(ports(rule for rule in rules if SCRAPER not in rule["from"]), [8000])

    def test_empty_list_closes_the_metrics_port(self):
        """An empty list must not render a rule without peers, which would allow everyone."""
        self.assertEqual(ports(ingress_rules({"metrics": {"from": []}})), [8000])


if __name__ == "__main__":
    unittest.main()
