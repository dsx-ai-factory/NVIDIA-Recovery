#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

cluster="${KUBERNETES_DEV_CLUSTER:-nvr-kubernetes-dev}"
context="kind-$cluster"
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
values_dir="$script_dir/../../../scripts/ci/e2e/services/values"

helm upgrade --install loki loki --repo https://grafana-community.github.io/helm-charts \
  --version 17.2.0 --kube-context "$context" --namespace recovery-dev \
  -f "$values_dir/loki.yaml" --set monitoring.serviceMonitor.enabled=false \
  --wait --timeout 5m
helm upgrade --install alloy alloy --repo https://grafana.github.io/helm-charts \
  --version 1.10.1 --kube-context "$context" --namespace recovery-dev \
  -f "$script_dir/alloy-values.yaml" --set-string "recovery.cluster=$cluster" \
  --set-string recovery.lokiPushURL=http://loki-gateway.recovery-dev.svc.cluster.local/loki/api/v1/push \
  --set-string 'controller.volumes.extra[0].hostPath.path=/run/log/journal' \
  --wait --timeout 5m
