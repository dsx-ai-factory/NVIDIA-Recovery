#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
pin="$(cat "$repo_root/deploy/tilt/attribution-source-ref")"
ref="${ATTRIBUTION_SOURCE_REF:-$pin}"

if [[ ! "$ref" =~ ^[0-9a-f]{40}$ ]]; then
  echo "error: attribution source must be a full lowercase Git commit SHA" >&2
  exit 2
fi

printf '%s\n' "$ref"
