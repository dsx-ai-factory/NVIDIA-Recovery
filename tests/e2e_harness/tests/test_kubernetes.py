# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Owned-cluster kubectl access, the container log reader, and the bare-Pod action collector tests use."""

from __future__ import annotations

import calendar
import json
import subprocess
import uuid
from pathlib import Path
from typing import Any

import pytest
from e2e_harness.kubernetes import (
    SCENARIO_OWNER_LABEL,
    OwnedCluster,
    await_container_log,
    container_log_output,
    created_pod,
    rfc3339_ns,
)

# 2026-12-17T10:00:00Z, computed independently of the parser under test.
BASE_SECONDS = calendar.timegm((2026, 12, 17, 10, 0, 0))


@pytest.mark.parametrize(
    ("stamp", "expected_ns"),
    [
        ("2026-12-17T10:00:00.000000001Z", BASE_SECONDS * 10**9 + 1),
        ("2026-12-17T10:00:01.5Z", (BASE_SECONDS + 1) * 10**9 + 500_000_000),
        ("2026-12-17T11:00:02+01:00", (BASE_SECONDS + 2) * 10**9),
        ("2026-12-17T10:00:03Z", (BASE_SECONDS + 3) * 10**9),
    ],
    ids=["nanosecond", "trimmed-fraction", "offset", "whole-second"],
)
def test_rfc3339_ns_keeps_nanosecond_source_times(stamp: str, expected_ns: int) -> None:
    """Runtimes trim trailing zeros and may report an offset; neither may shift a source time."""
    assert rfc3339_ns(stamp) == expected_ns


def fake_kubectl(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, script: str) -> OwnedCluster:
    """An owned cluster whose `kubectl` is the shell `script`, run as a real process through the harness."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    executable = bin_dir / "kubectl"
    executable.write_text(f"#!/bin/sh\n{script}\n")
    executable.chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_dir))
    return OwnedCluster(kubeconfig=tmp_path / "kubeconfig", context="kind-test")


def test_container_log_keeps_carriage_returns_and_the_final_newline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Log bytes reach the scenario as the runtime wrote them; a carriage return does not become a line break."""
    cluster = fake_kubectl(tmp_path, monkeypatch, r"printf '2026-12-17T10:00:03Z progress 50%%\rprogress 100%%\n'")

    output = container_log_output(cluster, namespace="ns", pod="p", container="worker")

    assert output == "2026-12-17T10:00:03Z progress 50%\rprogress 100%\n"


def exact_line(output: str) -> str | None:
    """Accept only the single timestamped line `ready`, as the Pod log test does."""
    return output if output == "2026-12-17T10:00:03Z ready\n" else None


def test_container_log_is_reread_until_the_runtime_records_the_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Ready container whose output the runtime has not recorded yet is read again, not failed."""
    reads = tmp_path / "reads"
    cluster = fake_kubectl(
        tmp_path,
        monkeypatch,
        # The first read finds nothing recorded yet; later reads find the line.
        f"if [ -e '{reads}' ]; then echo '2026-12-17T10:00:03Z ready'; fi; echo x >> '{reads}'",
    )

    output = await_container_log(cluster, exact_line, namespace="ns", pod="p", container="worker", interval=0)

    assert output == "2026-12-17T10:00:03Z ready\n"
    assert reads.read_text().count("x") == 2


def test_container_log_wait_reports_the_last_output_at_its_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Output that never is exactly the expected line fails within the bound and shows what was logged."""
    cluster = fake_kubectl(tmp_path, monkeypatch, "printf '2026-12-17T10:00:03Z ready\\nextra\\n'")

    with pytest.raises(AssertionError, match="extra"):
        await_container_log(cluster, exact_line, namespace="ns", pod="p", container="worker", within=0)


def test_failed_kubectl_reports_its_stderr(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A kubectl failure says why, not only its exit status."""
    cluster = fake_kubectl(tmp_path, monkeypatch, "echo 'Error from server (Forbidden): pods is forbidden' >&2; exit 1")

    with pytest.raises(RuntimeError, match="pods is forbidden"):
        cluster.kubectl("get", "pods")


class ApiServer:
    """Names Pods by name, as the API server does, and honors UID delete preconditions.

    With `create_error`, a create stores the Pod and then fails, as a create whose response timed out does.
    `lost_delete_response` does the same for a delete that the server applied.
    """

    def __init__(
        self,
        delete_error: BaseException | None = None,
        create_error: BaseException | None = None,
        lost_delete_response: BaseException | None = None,
    ) -> None:
        self.delete_error = delete_error
        self.create_error = create_error
        self.lost_delete_response = lost_delete_response
        self.pods: dict[str, dict[str, Any]] = {}

    def uids(self) -> dict[str, str]:
        return {name: pod["metadata"]["uid"] for name, pod in self.pods.items()}

    def replace(self, name: str, labels: dict[str, str] | None = None) -> str:
        """Another actor deletes the Pod and creates a new one with the same name."""
        self.pods[name] = {"metadata": {"name": name, "uid": str(uuid.uuid4()), "labels": labels or {}}}
        return self.pods[name]["metadata"]["uid"]

    def kubectl(self, *args: str, stdin: str | None = None, **_: Any) -> subprocess.CompletedProcess[str]:
        if args[0] == "create":
            admitted = json.loads(stdin or "")
            name = admitted["metadata"]["name"]
            if name in self.pods:
                raise RuntimeError("kubectl create failed: AlreadyExists")
            admitted["metadata"]["labels"]["admitted"] = "true"
            admitted["metadata"]["uid"] = str(uuid.uuid4())
            self.pods[name] = admitted
            if self.create_error is not None:
                raise self.create_error
            return self._ok(args, json.dumps(admitted))
        if args[0] == "get":
            assert args[1] == "pod"
            pod = self.pods.get(args[2])
            if pod is None:
                return self._ok(args, "")
            return self._ok(args, json.dumps(pod) if "json" in args else pod["metadata"]["uid"])
        assert args[:2] == ("delete", "--raw")
        if self.delete_error is not None:
            raise self.delete_error
        name = args[2].rsplit("/", 1)[1]
        if name not in self.pods or self.uids()[name] != json.loads(stdin or "")["preconditions"]["uid"]:
            raise RuntimeError("kubectl delete failed: NotFound or Conflict")
        del self.pods[name]
        if self.lost_delete_response is not None:
            raise self.lost_delete_response
        return self._ok(args, "")

    @staticmethod
    def _ok(args: tuple[str, ...], stdout: str) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(["kubectl", *args], 0, stdout, "")


POD = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "smoke", "labels": {"app": "smoke"}}}


def test_created_pod_yields_the_admitted_pod_and_deletes_it() -> None:
    """A test sees what admission changed, and its Pod is gone afterwards."""
    api = ApiServer()

    with created_pod(api, POD, namespace="recovery-dev") as admitted:  # type: ignore[arg-type]
        assert admitted["metadata"]["labels"]["app"] == "smoke"
        assert admitted["metadata"]["labels"]["admitted"] == "true"

    assert api.pods == {}


def test_created_pod_leaves_a_same_name_replacement_alone() -> None:
    """Cleanup removes only the incarnation the test created, never a successor that reused its name."""
    api = ApiServer()

    with created_pod(api, POD, namespace="recovery-dev"):  # type: ignore[arg-type]
        successor = api.replace("smoke")

    assert api.uids() == {"smoke": successor}


def test_created_pod_deletes_after_a_failed_test_without_replacing_its_failure() -> None:
    """A cleanup failure is reported on the test's failure, which still propagates unchanged."""
    api = ApiServer(subprocess.TimeoutExpired(["kubectl", "delete"], 180))

    with (
        pytest.raises(AssertionError, match="test failed") as raised,
        created_pod(api, POD, namespace="recovery-dev"),  # type: ignore[arg-type]
    ):
        raise AssertionError("test failed")

    assert getattr(raised.value, "__notes__", None)


def test_created_pod_fails_a_passing_test_whose_cleanup_fails() -> None:
    """A leaked Pod is not silently accepted when the test itself passed."""
    api = ApiServer(RuntimeError("kubectl delete failed: Forbidden"))

    with (
        pytest.raises(RuntimeError, match="Forbidden"),
        created_pod(api, POD, namespace="recovery-dev"),  # type: ignore[arg-type]
    ):
        pass

    assert "smoke" in api.pods


def test_created_pod_accepts_a_delete_whose_response_was_lost() -> None:
    """A delete that the server applied but kubectl timed out on removed the Pod, so a passing test still passes."""
    api = ApiServer(lost_delete_response=subprocess.TimeoutExpired(["kubectl", "delete"], 180))

    with created_pod(api, POD, namespace="recovery-dev"):  # type: ignore[arg-type]
        pass

    assert api.pods == {}


def test_created_pod_removes_a_pod_whose_create_response_was_lost() -> None:
    """A create that reached the server but timed out leaves no Pod behind, and its failure still propagates."""
    api = ApiServer(create_error=subprocess.TimeoutExpired(["kubectl", "create"], 180))

    with (
        pytest.raises(subprocess.TimeoutExpired),
        created_pod(api, POD, namespace="recovery-dev"),  # type: ignore[arg-type]
    ):
        pytest.fail("the body must not run when create failed")

    assert api.pods == {}


def test_created_pod_never_removes_a_pod_it_did_not_create() -> None:
    """A failed create leaves alone a same-name Pod without this call's ownership label."""
    api = ApiServer()
    foreign = api.replace("smoke", {SCENARIO_OWNER_LABEL: "another-owner"})

    with (
        pytest.raises(RuntimeError, match="AlreadyExists"),
        created_pod(api, POD, namespace="recovery-dev"),  # type: ignore[arg-type]
    ):
        pytest.fail("the body must not run when create failed")

    assert api.uids() == {"smoke": foreign}
