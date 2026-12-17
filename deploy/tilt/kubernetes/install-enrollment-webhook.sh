#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

# Development-only enrollment webhook wiring for the owned Kind profile.
#   render            print the serving-certificate Secret and the production
#                     webhook registration rendered for recovery-dev with a
#                     local CA. Tilt applies them with the enrollment Deployment,
#                     so the registration never outlives the server. No cluster
#                     access.
#   enable-namespace  label recovery-dev as an enrollment namespace, after
#                     verifying the owned cluster's identity.
# The CA never leaves this profile's state directory and the cluster.
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=deploy/tilt/kubernetes/owned-cluster.sh
source "$script_dir/owned-cluster.sh"
pki="$owned_state/enrollment-pki"
service=nvidia-recovery-enrollment
namespace=nvidia-recovery
workload_namespace=recovery-dev

case "${1:-}" in
  render)
    mkdir -p "$pki"
    if [[ ! -s "$pki/tls.crt" ]]; then
      openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=nvr-dev-enrollment-ca" \
        -keyout "$pki/ca.key" -out "$pki/ca.crt" 2>/dev/null
      openssl req -newkey rsa:2048 -nodes -subj "/CN=$service.$namespace.svc" \
        -keyout "$pki/tls.key" -out "$pki/tls.csr" 2>/dev/null
      printf 'subjectAltName=DNS:%s.%s.svc,DNS:%s.%s.svc.cluster.local\n' \
        "$service" "$namespace" "$service" "$namespace" > "$pki/san.ext"
      openssl x509 -req -days 365 -in "$pki/tls.csr" -CA "$pki/ca.crt" -CAkey "$pki/ca.key" \
        -CAcreateserial -extfile "$pki/san.ext" -out "$pki/tls.crt" 2>/dev/null
    fi
    b64() { base64 < "$1" | tr -d '\n'; }
    cat <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: $service-tls
  namespace: $namespace
type: kubernetes.io/tls
data:
  tls.crt: $(b64 "$pki/tls.crt")
  tls.key: $(b64 "$pki/tls.key")
---
EOF
    # Render the namespace placeholder and add the CA to each clientConfig so
    # the registrations never exist without a trusted serving certificate.
    sed "s/\${KUBERNETES_ENROLLMENT_NAMESPACE}/$workload_namespace/g" \
      "$owned_repo_root/kubernetes-enrollment/config/webhooks.yaml" |
      awk -v ca="$(b64 "$pki/ca.crt")" '{print} /^    clientConfig:$/ {print "      caBundle: " ca}'
    ;;
  enable-namespace)
    require_owned_cluster
    "${kubectl[@]}" label namespace "$workload_namespace" recovery.nvidia.com/enabled=true --overwrite
    ;;
  *)
    echo "usage: $0 {render|enable-namespace}" >&2
    exit 2
    ;;
esac
