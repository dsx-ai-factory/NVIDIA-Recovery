#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

# Install the recovery stack's node system-log collector, a second Alloy
# release beside the Pod log collector, into the verified owned cluster.
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/tilt/kubernetes/owned-cluster.sh
source "$script_dir/owned-cluster.sh"
require_owned_cluster
"${helm[@]}" upgrade --install alloy-node-syslog alloy --repo https://grafana.github.io/helm-charts \
  --version 1.10.1 --namespace recovery-dev \
  -f "$script_dir/alloy-node-syslog-values.yaml" --wait --timeout 5m
