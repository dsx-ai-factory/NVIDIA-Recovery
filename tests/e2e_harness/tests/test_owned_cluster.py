# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Tests act only on the Kind cluster deploy/tilt/kubernetes/dev.sh created and recorded as owned."""

from __future__ import annotations

from pathlib import Path

import pytest
from e2e_harness import kubernetes
from e2e_harness.kubernetes import ClusterNotOwned, OwnedCluster, owned_cluster_from_environment

CLUSTER = "nvr-owner-test"
CONTEXT = f"kind-{CLUSTER}"
OWNED_UID = "0b5e7a52-6a8f-4f0e-9d0a-5d1c1c2f3a41"


class Profile:
    """The state dev.sh leaves for a cluster, and a fake kubectl that answers as that cluster's API server would.

    The fake records every argument vector, so a test can show which kubeconfig and context each call used.
    """

    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.state = root / "deploy" / "tilt" / "tmp" / CLUSTER
        self.state.mkdir(parents=True)
        self.kubeconfig = self.state / "kubeconfig"
        self.kubeconfig.write_text("apiVersion: v1\nkind: Config\n")
        (self.state / "owned").write_text(OWNED_UID + "\n")
        self.calls = root / "calls"
        bin_dir = root / "bin"
        bin_dir.mkdir()
        kubectl = bin_dir / "kubectl"
        kubectl.write_text(
            "#!/bin/sh\n"
            f'echo "$*" >> "{self.calls}"\n'
            'case "$*" in\n'
            '  *current-context*) echo "$FAKE_CURRENT_CONTEXT" ;;\n'
            '  *kube-system*) printf %s "$FAKE_LIVE_UID" ;;\n'
            "  *) exit 1 ;;\n"
            "esac\n"
        )
        kubectl.chmod(0o755)
        monkeypatch.setattr(kubernetes, "REPOSITORY", root)
        monkeypatch.setenv("PATH", str(bin_dir))
        monkeypatch.setenv("KUBERNETES_DEV_CLUSTER", CLUSTER)
        monkeypatch.setenv("KUBECONFIG", str(self.kubeconfig))
        monkeypatch.setenv("LAUNCHER_KUBERNETES_JOBSET_CONTEXT", CONTEXT)
        monkeypatch.setenv("FAKE_CURRENT_CONTEXT", CONTEXT)
        monkeypatch.setenv("FAKE_LIVE_UID", OWNED_UID)

    def argvs(self) -> list[str]:
        return self.calls.read_text().splitlines() if self.calls.exists() else []


@pytest.fixture
def profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Profile:
    return Profile(tmp_path, monkeypatch)


def test_the_recorded_cluster_is_selected_and_every_check_is_pinned_to_it(profile: Profile) -> None:
    """The verified cluster carries the profile's kubeconfig and context, and no check relied on ambient selection."""
    cluster = owned_cluster_from_environment()

    assert cluster == OwnedCluster(kubeconfig=profile.kubeconfig, context=CONTEXT)
    assert profile.argvs()
    assert all(f"--kubeconfig {profile.kubeconfig}" in argv for argv in profile.argvs())
    (identity,) = [argv for argv in profile.argvs() if "kube-system" in argv]
    assert f"--context {CONTEXT}" in identity


def test_another_kubeconfig_is_refused(profile: Profile, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """An ambient KUBECONFIG could point at a real cluster; it is refused before any kubectl call."""
    other = tmp_path / "other-kubeconfig"
    other.write_text("apiVersion: v1\nkind: Config\n")
    monkeypatch.setenv("KUBECONFIG", str(other))

    with pytest.raises(ClusterNotOwned, match="KUBECONFIG"):
        owned_cluster_from_environment()
    assert profile.argvs() == []


def test_a_cluster_without_an_ownership_record_is_refused(profile: Profile) -> None:
    """A cluster dev.sh did not record as created, such as one that merely shares the name, is never used."""
    (profile.state / "owned").unlink()

    with pytest.raises(ClusterNotOwned, match="no owned"):
        owned_cluster_from_environment()


@pytest.mark.parametrize(
    ("variable", "value"),
    [("LAUNCHER_KUBERNETES_JOBSET_CONTEXT", "kind-production"), ("FAKE_CURRENT_CONTEXT", "kind-production")],
    ids=["launcher-context", "kubeconfig-current-context"],
)
def test_another_context_is_refused(
    profile: Profile, monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    """Both the launcher and port-forwards must select the owned context; either one pointing elsewhere is refused."""
    monkeypatch.setenv(variable, value)

    with pytest.raises(ClusterNotOwned, match="kind-"):
        owned_cluster_from_environment()


def test_a_recreated_cluster_with_the_same_name_is_refused(profile: Profile, monkeypatch: pytest.MonkeyPatch) -> None:
    """A replacement cluster has a new kube-system UID, so the ownership record no longer describes it."""
    monkeypatch.setenv("FAKE_LIVE_UID", "a-different-cluster-uid")

    with pytest.raises(ClusterNotOwned, match="identity changed"):
        owned_cluster_from_environment()
