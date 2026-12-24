#!/usr/bin/env bash

# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
scripts_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.common.sh
. "${scripts_dir}/lib.common.sh"
ensure_tools
ensure_textfile_dir

# Aggregate on the server to avoid parsing every target in a large cluster.
# Empty vectors are healthy. A proxy page or a partial response must fail.
body=$(mktemp)
trap 'rm -f "$body"' EXIT
if [[ -n "${PROM_URL:-}" ]] &&
  http_code=$(curl --max-time 5 --connect-timeout 5 -sSfL \
    ${PROM_TOKEN:+-H "Authorization: Bearer ${PROM_TOKEN}"} ${PROM_TENANT:+-H "X-Scope-OrgID: ${PROM_TENANT}"} \
    --get --data-urlencode "query=count(up)" \
    -o "$body" -w "%{http_code}" "${PROM_URL}/api/v1/query") &&
  [[ "$http_code" == "200" ]] &&
  jq -es 'length == 1 and (.[0] |
    .status == "success" and .data.resultType == "vector" and
    (.data.result | type == "array" and all(.[];
      (.metric | type == "object") and
      (.value | type == "array" and length == 2 and
        (.[0] | type == "number") and (.[1] | type == "string" and test("^[0-9]+([.]0+)?\\z"))))))' "$body" >/dev/null 2>&1; then
  write_prom_file dependency_checker_prometheus.prom <<<'dependency_checker_test_status{test="prometheus"} 1'
  exit 0
else
  write_prom_file dependency_checker_prometheus.prom <<<'dependency_checker_test_status{test="prometheus"} 0'
  exit 1
fi
