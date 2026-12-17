# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# shellcheck shell=bash

# Source from a script that installs into the profile's Kind cluster. It
# repeats dev.sh's ownership check and leaves kubectl and helm argument arrays
# pinned to the owned kubeconfig and context, so an ambient KUBECONFIG or
# current context can never redirect an install.
owned_cluster="${KUBERNETES_DEV_CLUSTER:-nvr-kubernetes-dev}"
[[ "$owned_cluster" =~ ^[a-z0-9][a-z0-9-]*$ ]] || {
  echo 'KUBERNETES_DEV_CLUSTER must be a lowercase DNS label' >&2; exit 2;
}
owned_repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
owned_state="$owned_repo_root/deploy/tilt/tmp/$owned_cluster"
owned_kubeconfig="$owned_state/kubeconfig"
owned_context="kind-$owned_cluster"

require_owned_cluster() {
  [[ -s "$owned_state/owned" && -f "$owned_kubeconfig" ]] || {
    echo "No owned development cluster in $owned_state" >&2; exit 1;
  }
  kubectl=(kubectl --kubeconfig "$owned_kubeconfig" --context "$owned_context" --request-timeout=30s)
  # shellcheck disable=SC2034 # used by the sourcing script
  helm=(helm --kubeconfig "$owned_kubeconfig" --kube-context "$owned_context")
  local uid
  uid="$("${kubectl[@]}" get namespace kube-system -o jsonpath='{.metadata.uid}')"
  [[ "$uid" == "$(cat "$owned_state/owned")" ]] || {
    echo 'Cluster identity changed; refusing to install into it' >&2; exit 1;
  }
}
