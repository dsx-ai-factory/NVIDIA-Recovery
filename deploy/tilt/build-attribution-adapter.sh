#!/usr/bin/env bash

# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

if (( $# != 1 )); then
  echo "usage: $0 ATTRIBUTION_SOURCE_DIR" >&2
  exit 2
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/../.." && pwd)"
client_dir="$1/service/service-app/nvidia_attribution_client"

: "${EXPECTED_REF:?Tilt must provide EXPECTED_REF}"
if [[ ! -f "$client_dir/pyproject.toml" || ! -d "$client_dir/nvidia_attribution_client" ]]; then
  echo "error: upstream generated client is missing from $client_dir" >&2
  exit 1
fi

# linux/amd64 is the qualified default; linux/arm64 is a local opt-in.
platform="${ATTRIBUTION_BUILD_PLATFORM:-linux/amd64}"
case "$platform" in
  linux/amd64 | linux/arm64) ;;
  *) echo "error: ATTRIBUTION_BUILD_PLATFORM must be linux/amd64 or linux/arm64, not $platform" >&2; exit 2 ;;
esac

exec docker buildx build \
  --load \
  --platform "$platform" \
  --file "$repo_root/attribution_adapter/Dockerfile" \
  --build-context "attribution-client=$client_dir" \
  --ulimit nofile=65536:65536 \
  --progress=plain \
  --tag "$EXPECTED_REF" \
  "$repo_root"
