#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../../.." && pwd)"
export KUBERNETES_DEV_CLUSTER="${KUBERNETES_DEV_CLUSTER:-nvr-kubernetes-dev}"
[[ "$KUBERNETES_DEV_CLUSTER" =~ ^[a-z0-9][a-z0-9-]*$ ]] || {
  echo 'KUBERNETES_DEV_CLUSTER must be a lowercase DNS label' >&2; exit 2;
}
state="$repo_root/deploy/tilt/tmp/$KUBERNETES_DEV_CLUSTER"
export KUBECONFIG="$state/kubeconfig"
export LAUNCHER_KUBERNETES_JOBSET_CONTEXT="kind-$KUBERNETES_DEV_CLUSTER"
export KUBERNETES_JOURNAL_INJECTOR_IMAGE="${KUBERNETES_JOURNAL_INJECTOR_IMAGE:-kindest/node:v1.35.0@sha256:4613778f3cfcd10e615029370f5786704559103cf27bef934597ba562b269661}"

require_owned() {
  [[ -s "$state/owned" && -f "$KUBECONFIG" ]] || {
    echo "No owned development cluster; run $0 up first" >&2; exit 1;
  }
  uid="$(kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" --request-timeout=15s get namespace kube-system -o jsonpath='{.metadata.uid}')"
  [[ "$uid" == "$(cat "$state/owned")" ]] || {
    echo 'Cluster identity changed; refusing to use or delete it' >&2; exit 1;
  }
}

case "${1:-}" in
  up)
    shift
    mkdir -p "$state"
    # Never replace an unrelated cluster merely because its name matches.
    clusters="$(kind get clusters)"
    if printf '%s\n' "$clusters" | grep -Fxq "$KUBERNETES_DEV_CLUSTER"; then
      require_owned
    else
      rm -f "$state/owned"
      create_status=0
      kind create cluster --name "$KUBERNETES_DEV_CLUSTER" \
        --kubeconfig "$KUBECONFIG" --image "$KUBERNETES_JOURNAL_INJECTOR_IMAGE" \
        --config "${KUBERNETES_DEV_KIND_CONFIG:-$script_dir/kind.yaml}" --wait 180s \
        || create_status=$?
      # A readiness failure can leave a usable API server. Record its identity
      # before returning the failure so a later up/down can recover safely.
      if uid="$(kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" --request-timeout=15s \
          get namespace kube-system -o jsonpath='{.metadata.uid}')" && [[ -n "$uid" ]]; then
        printf '%s\n' "$uid" > "$state/owned"
      else
        # This invocation attempted a new cluster after checking that none
        # existed. Remove it if we cannot establish an identity for later use.
        echo 'Could not identify the new cluster; cleaning up the bootstrap attempt' >&2
        if kind delete cluster --name "$KUBERNETES_DEV_CLUSTER" --kubeconfig "$KUBECONFIG"; then
          rm -f "$state/owned" "$KUBECONFIG"
        else
          echo "Bootstrap cleanup failed; retained state in $state for manual recovery" >&2
        fi
        if (( create_status == 0 )); then create_status=1; fi
        exit "$create_status"
      fi
      if (( create_status != 0 )); then
        exit "$create_status"
      fi
    fi
    # Tilt retains the same build/deploy model as the existing local workflow.
    if (( $# == 0 )); then set -- up; fi
    exec tilt "$@" --file "$script_dir/Tiltfile"
    ;;
  test)
    shift
    require_owned
    kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" -n jobset-system \
      rollout status deployment/jobset-controller-manager --timeout=120s
    kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" -n recovery-dev \
      rollout status deployment/mock-advice-gateway --timeout=120s
    kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" -n recovery-dev \
      rollout status deployment/advice-operator --timeout=120s
    kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" -n recovery-dev \
      rollout status daemonset/alloy --timeout=120s
    kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" -n recovery-dev \
      rollout status deployment/loki-gateway --timeout=120s
    kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" -n recovery-dev \
      rollout status statefulset/loki --timeout=120s
    report="$(mktemp -d "$state/run-XXXXXXXX")"
    # Each invocation gets its own loopback port; scoped fixture state permits
    # simultaneous pytest workers and independent test invocations.
    kubectl --context "$LAUNCHER_KUBERNETES_JOBSET_CONTEXT" -n recovery-dev \
      port-forward --address 127.0.0.1 service/mock-advice-gateway :8081 \
      >"$report/fixture-port-forward.log" 2>&1 &
    forward_pid=$!
    trap 'kill "$forward_pid" 2>/dev/null || true; wait "$forward_pid" 2>/dev/null || true' EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    port=''
    for ((attempt = 0; attempt < 30; attempt++)); do
      port="$(awk '/Forwarding from 127.0.0.1:/ {split($3, address, ":"); print address[2]; exit}' "$report/fixture-port-forward.log")"
      if [[ -n "$port" ]]; then break; fi
      if ! kill -0 "$forward_pid" 2>/dev/null; then break; fi
      sleep 1
    done
    if [[ -z "$port" ]]; then
      cat "$report/fixture-port-forward.log" >&2
      echo 'Advice fixture port-forward did not become ready' >&2
      exit 1
    fi
    export ADVICE_FIXTURE_URL="http://127.0.0.1:$port"
    cd "$repo_root"
    uv run --locked --group e2e pytest tests/e2e_kubernetes \
      --launcher kubernetes-jobset --basetemp "$report/pytest" \
      --trace-output "$report/trace.json" --junitxml "$report/junit.xml" "$@"
    ;;
  down)
    require_owned
    kind delete cluster --name "$KUBERNETES_DEV_CLUSTER" --kubeconfig "$KUBECONFIG"
    rm -f "$state/owned" "$KUBECONFIG"
    ;;
  *)
    echo "usage: $0 {up [up|ci] [tilt options...]|test [pytest options...]|down}" >&2
    exit 2
    ;;
esac
