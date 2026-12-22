# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Check gateway listener ports and Service targets, including same-Pod proxies.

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


def gateway_container(resources):
    """Find the API Gateway container even when a proxy shares the Pod."""
    deployment = next(r for r in resources if r and r["kind"] == "Deployment")
    return next(c for c in deployment["spec"]["template"]["spec"]["containers"] if c["name"] == "api-gateway")


class GatewayListenerPortsTest(unittest.TestCase):
    """Ensure the gateway listens where the Pod exposes its ports."""

    def test_custom_service_ports_keep_listeners_and_probes_fixed(self):
        """Named targets and probes resolve to the Gateway's fixed sockets."""
        for public in (True, False):
            with self.subTest(public=public):
                result = render(
                    {
                        "ports": {"rest": 18080, "grpc": 19090, "restInternal": 18081, "grpcInternal": 19091},
                        "servicePorts": {"grpc": 9091},
                        "externalService": {"enabled": public},
                    }
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                resources = [r for r in yaml.safe_load_all(result.stdout) if r]
                gateway = gateway_container(resources)
                env = {e["name"]: e.get("value") for e in gateway["env"]}
                ports = {p["name"]: p["containerPort"] for p in gateway["ports"]}
                for probe in ("livenessProbe", "readinessProbe"):
                    target = gateway[probe]["httpGet"]["port"]
                    self.assertEqual(ports.get(target, target), 8081)
                self.assertEqual(env.get("HEIMDALL_INTERNAL_HTTP_SERVER_ENDPOINT"), "0.0.0.0:8081")
                self.assertEqual(env.get("HEIMDALL_INTERNAL_GRPC_SERVER_ENDPOINT"), "0.0.0.0:9091")
                self.assertEqual(env["HEIMDALL_ENABLE_EXTERNAL_ENDPOINTS"], str(public).lower())
                if public:
                    self.assertEqual(env.get("HEIMDALL_HTTP_SERVER_ENDPOINT"), "0.0.0.0:8080")
                    self.assertEqual(env.get("HEIMDALL_GRPC_SERVER_ENDPOINT"), "0.0.0.0:9090")
                services = [r for r in resources if r["kind"] == "Service"]
                self.assertEqual(len(services), 2 if public else 1)
                for service in services:
                    internal = service["metadata"]["name"].endswith("-internal")
                    published = {p["name"]: p for p in service["spec"]["ports"]}
                    self.assertEqual(published["rest"]["port"], 18080)
                    self.assertEqual(published["grpc"]["port"], 9091)
                    self.assertEqual(ports[published["rest"]["targetPort"]], 8081 if internal else 8080)
                    self.assertEqual(ports[published["grpc"]["targetPort"]], 9091 if internal else 9090)


    def test_existing_numeric_targets_still_reach_gateway(self):
        """Existing numeric targets still reach the process defaults."""
        result = render(
            {
                "ports": {"rest": 18080, "grpc": 19090, "restInternal": 18081, "grpcInternal": 19091},
                "externalService": {"targetPorts": {"grpc": 9090}},
                "internalService": {"targetPorts": {"rest": 8081}},
            }
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        resources = list(yaml.safe_load_all(result.stdout))
        gateway = gateway_container(resources)
        env = {e["name"]: e.get("value") for e in gateway["env"]}
        container_ports = {p["name"]: p["containerPort"] for p in gateway["ports"]}
        for resource in resources:
            if not resource or resource["kind"] != "Service":
                continue
            internal = resource["metadata"]["name"].endswith("-internal")
            service_ports = {p["name"]: p for p in resource["spec"]["ports"]}
            if internal:
                self.assertEqual((service_ports["rest"]["port"], service_ports["rest"]["targetPort"]), (18080, 8081))
                self.assertEqual(env["HEIMDALL_INTERNAL_HTTP_SERVER_ENDPOINT"], "0.0.0.0:8081")
                self.assertEqual(container_ports[gateway["readinessProbe"]["httpGet"]["port"]], 8081)
            else:
                self.assertEqual((service_ports["grpc"]["port"], service_ports["grpc"]["targetPort"]), (19090, 9090))
                self.assertEqual(env["HEIMDALL_GRPC_SERVER_ENDPOINT"], "0.0.0.0:9090")
                self.assertEqual(container_ports["grpc"], 9090)

    def test_rejects_overlapping_active_listeners(self):
        for options in (
            {
                "ports": {"rest": 8081},
                "auth": {"trustHeaderBasedIdentity": True},
                "externalService": {"targetPorts": {"rest": 4180, "grpc": 4181}},
            },
            {
                "otel": {"enabled": True},
                "metricsTelemetry": {"enabled": True, "serverEndpoint": "[::]:9091"},
            },
        ):
            with self.subTest(options=options):
                result = render(options)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("bind port", result.stderr)

    def test_metrics_routes_follow_bind_port_without_changing_service_port(self):
        """Service clients and Pod scrapers reach the same process listener."""
        for endpoint, bind_port in (
            ("0.0.0.0:19092", 19092),
            ("[::]:19092", 19092),
            (":19092", 19092),
            (":1", 1),
            ("gateway.example.test:65535", 65535),
        ):
            with self.subTest(endpoint=endpoint):
                result = render(
                    {
                        "otel": {"enabled": True},
                        "metricsTelemetry": {"enabled": True, "port": 9092, "serverEndpoint": endpoint},
                    }
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                resources = [r for r in yaml.safe_load_all(result.stdout) if r]
                pod = next(r["spec"]["template"] for r in resources if r["kind"] == "Deployment")
                service = next(
                    r for r in resources if r["kind"] == "Service" and r["metadata"]["name"].endswith("-internal")
                )
                service_port = next(p for p in service["spec"]["ports"] if p["name"] == "metrics")
                gateway = gateway_container(resources)
                ports = {p["name"]: p["containerPort"] for p in gateway["ports"]}
                env = {e["name"]: e.get("value") for e in gateway["env"]}

                self.assertEqual(env["HEIMDALL_METRICS_TELEMETRY_SERVER_ENDPOINT"], endpoint)
                self.assertEqual(service_port["port"], 9092)
                self.assertEqual(ports[service_port["targetPort"]], bind_port)
                self.assertEqual(pod["metadata"]["annotations"]["prometheus.io/port"], str(bind_port))

    def test_rejects_invalid_active_metrics_endpoints(self):
        """An invalid process bind must stop rendering before creating metrics routes."""
        for endpoint in ("0.0.0.0", "localhost:", ":http", "::1:19092", ":0", ":65536"):
            with self.subTest(endpoint=endpoint):
                result = render(
                    {
                        "otel": {"enabled": True},
                        "metricsTelemetry": {"enabled": True, "serverEndpoint": endpoint},
                    }
                )
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn("metricsTelemetry.serverEndpoint", result.stderr)

    def test_trusted_gateway_can_share_public_port_on_distinct_addresses(self):
        values = {
            "auth": {"trustHeaderBasedIdentity": True},
            "externalService": {"targetPorts": {"rest": 4180, "grpc": 4181}},
            "otel": {"enabled": True},
            "metricsTelemetry": {"enabled": True, "port": 9092},
        }
        endpoints = (
            ("127.0.0.2:8080", True),
            ("[::1]:8080", True),
            ("[::ffff:7f00:2]:8080", True),
            ("192.0.2.10:8080", False),
        )
        for endpoint, pod_local in endpoints:
            with self.subTest(endpoint=endpoint):
                values["metricsTelemetry"]["serverEndpoint"] = endpoint
                result = render(values)
                self.assertEqual(result.returncode, 0, result.stderr)
                resources = [r for r in yaml.safe_load_all(result.stdout) if r]
                gateway = gateway_container(resources)
                pod = next(r["spec"]["template"] for r in resources if r["kind"] == "Deployment")
                service = next(
                    r for r in resources if r["kind"] == "Service" and r["metadata"]["name"].endswith("-internal")
                )
                metrics = next((p for p in service["spec"]["ports"] if p["name"] == "metrics"), None)
                ports = [p["containerPort"] for p in gateway["ports"]]
                self.assertEqual(len(ports), len(set(ports)))
                self.assertEqual(pod["metadata"].get("annotations", {}).get("prometheus.io/port"),
                                 None if pod_local else "8080")
                if pod_local:
                    self.assertIsNone(metrics)
                else:
                    self.assertEqual((metrics["port"], metrics["targetPort"]), (9092, 8080))

    def test_trusted_gateway_still_rejects_overlapping_metrics_addresses(self):
        endpoints = (
            ":8080",
            "127.0.0.1:8080",
            "0.0.0.0:8080",
            "[0:0:0:0:0:0:0:0]:8080",
            "[::ffff:7f00:1]:8080",
            "[0:0:0:0:0:ffff:127.0.0.1]:8080",
            "[::ffff:0:0]:8080",
            "localhost:8080",
            "metrics.example.test:8080",
        )
        for endpoint in endpoints:
            with self.subTest(endpoint=endpoint):
                result = render(
                    {
                        "auth": {"trustHeaderBasedIdentity": True},
                        "externalService": {"targetPorts": {"rest": 4180, "grpc": 4181}},
                        "otel": {"enabled": True},
                        "metricsTelemetry": {"enabled": True, "serverEndpoint": endpoint},
                    }
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("bind port", result.stderr)

    def test_metrics_service_port_cannot_overlap_other_service_ports(self):
        """Kubernetes identifies TCP Service ports by their published number."""
        for shared in (8080, 9090):
            with self.subTest(service_port=shared):
                result = render(
                    {
                        "otel": {"enabled": True},
                        "metricsTelemetry": {"enabled": True, "port": shared, "serverEndpoint": ":19092"},
                    }
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("metricsTelemetry.port", result.stderr)

    def test_rest_and_grpc_service_ports_must_differ(self):
        for external in (
            {"enabled": False},
            {"enabled": True, "targetPorts": {"rest": 8080, "grpc": 9090}},
        ):
            with self.subTest(external=external):
                result = render(
                    {
                        "ports": {"rest": 18080},
                        "servicePorts": {"grpc": 18080},
                        "externalService": external,
                    }
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("published REST and gRPC ports must differ", result.stderr)

    def test_metrics_cannot_share_an_overridden_service_port(self):
        result = render(
            {
                "servicePorts": {"grpc": 19090},
                "otel": {"enabled": True},
                "metricsTelemetry": {"enabled": True, "port": 19090, "serverEndpoint": ":19092"},
            }
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("metricsTelemetry.port", result.stderr)

    def test_gateway_api_routes_use_the_published_service_ports(self):
        for overrides, expected in (
            ({}, {"rest": 8080, "grpc": 9090}),
            ({"ports": {"rest": 18080, "grpc": 19090}}, {"rest": 18080, "grpc": 19090}),
            ({"ports": {"grpc": 19090}, "servicePorts": {"rest": 19091}}, {"rest": 19091, "grpc": 19090}),
            ({"servicePorts": {"rest": 18080, "grpc": 19090}}, {"rest": 18080, "grpc": 19090}),
        ):
            with self.subTest(overrides=overrides):
                result = render(
                    {
                        "global": {"routing": {"type": "gateway"}, "gateway": {"parentRef": {"name": "gateway"}}},
                        "ingress": {"enabled": True, "fqdn": "gateway.example.test"},
                        "externalService": {"enabled": True},
                        **overrides,
                    }
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                resources = [r for r in yaml.safe_load_all(result.stdout) if r]
                service = next(
                    r for r in resources if r["kind"] == "Service" and not r["metadata"]["name"].endswith("-internal")
                )
                published = {p["name"]: p["port"] for p in service["spec"]["ports"]}
                self.assertEqual(published, expected)
                for kind, name in (("HTTPRoute", "rest"), ("GRPCRoute", "grpc")):
                    with self.subTest(kind=kind):
                        route = next(r for r in resources if r["kind"] == kind)
                        backend = route["spec"]["rules"][0]["backendRefs"][0]
                        self.assertEqual(backend["name"], service["metadata"]["name"])
                        self.assertEqual(backend["port"], published[name])

    def test_inactive_listeners_do_not_reserve_ports(self):
        for otel, metrics in ((False, True), (True, False)):
            for endpoint in ("0.0.0.0:9091", "localhost"):
                with self.subTest(otel=otel, metrics=metrics, endpoint=endpoint):
                    result = render(
                        {
                            "ports": {"grpc": 9091},
                            "externalService": {"enabled": False},
                            "otel": {"enabled": otel},
                            "metricsTelemetry": {"enabled": metrics, "serverEndpoint": endpoint},
                        }
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)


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
                env = {e["name"]: e.get("value") for e in gateway_container(resources)["env"]}
                self.assertEqual(env.get("HEIMDALL_HTTP_SERVER_ENDPOINT"), "127.0.0.1:8080")
                self.assertEqual(env.get("HEIMDALL_GRPC_SERVER_ENDPOINT"), "127.0.0.1:9090")
                service = next(
                    r
                    for r in resources
                    if r and r["kind"] == "Service" and not r["metadata"]["name"].endswith("-internal")
                )
                self.assertEqual(
                    {p["name"]: (p["port"], p["targetPort"]) for p in service["spec"]["ports"]},
                    {"rest": (8080, targets["rest"]), "grpc": (9090, targets["grpc"])},
                )

    def test_service_override_preserves_custom_proxy_backend_ports(self):
        """An existing sidecar keeps its loopback endpoints during upgrade."""
        result = render(
            {
                "auth": {"trustHeaderBasedIdentity": True},
                "ports": {"rest": 18080, "grpc": 19090},
                "servicePorts": {"rest": 8080, "grpc": 9090},
                "externalService": {"enabled": True, "targetPorts": {"rest": 4180, "grpc": 4181}},
            }
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        resources = [r for r in yaml.safe_load_all(result.stdout) if r]
        env = {e["name"]: e.get("value") for e in gateway_container(resources)["env"]}
        self.assertEqual(env["HEIMDALL_HTTP_SERVER_ENDPOINT"], "127.0.0.1:18080")
        self.assertEqual(env["HEIMDALL_GRPC_SERVER_ENDPOINT"], "127.0.0.1:19090")
        service = next(r for r in resources if r["kind"] == "Service" and not r["metadata"]["name"].endswith("-internal"))
        self.assertEqual(
            {p["name"]: (p["port"], p["targetPort"]) for p in service["spec"]["ports"]},
            {"rest": (8080, 4180), "grpc": (9090, 4181)},
        )

    def test_public_service_requires_proxy_targets_in_trusted_mode(self):
        for target in ("rest-internal", "grpc-internal", 8081, 9091):
            with self.subTest(target=target):
                result = render(
                    {
                        "auth": {"trustHeaderBasedIdentity": True},
                        "externalService": {"enabled": True, "targetPorts": {"rest": 4180, "grpc": target}},
                    }
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("must target the same-Pod proxy", result.stderr)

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
