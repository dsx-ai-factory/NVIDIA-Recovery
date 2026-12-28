#!/usr/bin/env bash

# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

# Runs Kubernetes API integration tests against a real API server and etcd.
# setup-envtest downloads the pinned binaries into .cache/envtest on first use
# and verifies them against the published release checksums.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/lib.sh"
# shellcheck source=go-tool-versions.env
source "$SCRIPT_DIR/go-tool-versions.env"
: "${DISCOVERY_SETUP_ENVTEST_VERSION:?DISCOVERY_SETUP_ENVTEST_VERSION is required}"
: "${DISCOVERY_ENVTEST_K8S_VERSION:?DISCOVERY_ENVTEST_K8S_VERSION is required}"

# Modules with envtest suites.
envtest_modules=(kubernetes-job-controller kubernetes-enrollment)

ci_require_command go
tools_bin="${GO_TOOLS_BIN:-$REPO_ROOT/.cache/go-tools/bin}"
mkdir -p "$tools_bin"
ci_log "installing setup-envtest $DISCOVERY_SETUP_ENVTEST_VERSION"
GOBIN="$tools_bin" go install -p=1 \
    "sigs.k8s.io/controller-runtime/tools/setup-envtest@$DISCOVERY_SETUP_ENVTEST_VERSION"

# The tests skip when KUBEBUILDER_ASSETS is empty, so a failed or empty
# resolution must stop here rather than let the run pass without an API server.
if ! assets="$("$tools_bin/setup-envtest" use "$DISCOVERY_ENVTEST_K8S_VERSION" --bin-dir "$REPO_ROOT/.cache/envtest" -p path)"; then
    echo "setup-envtest could not provide Kubernetes $DISCOVERY_ENVTEST_K8S_VERSION binaries" >&2
    exit 1
fi
if [[ -z "$assets" || ! -x "$assets/kube-apiserver" || ! -x "$assets/etcd" ]]; then
    echo "envtest binaries for Kubernetes $DISCOVERY_ENVTEST_K8S_VERSION are unavailable: '$assets'" >&2
    exit 1
fi
apiserver_version="$("$assets/kube-apiserver" --version)"
if [[ "$apiserver_version" != "Kubernetes v$DISCOVERY_ENVTEST_K8S_VERSION" ]]; then
    echo "expected Kubernetes v$DISCOVERY_ENVTEST_K8S_VERSION in $assets; found: $apiserver_version" >&2
    exit 1
fi

for module in "${envtest_modules[@]}"; do
    ci_log "testing $module against $apiserver_version"
    (
        cd "$REPO_ROOT/$(ci_go_package_dir "$module")"
        KUBEBUILDER_ASSETS="$assets" go test -count=1 -race .
    )
done
