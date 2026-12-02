#!/usr/bin/env bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
pin="$(cat "$script_dir/attribution-source-ref")"
ref="${ATTRIBUTION_SOURCE_REF:-$pin}"

if [[ ! "$ref" =~ ^[0-9a-f]{40}$ ]]; then
  echo "error: attribution source must be a full lowercase Git commit SHA" >&2
  exit 2
fi

printf '%s\n' "$ref"
