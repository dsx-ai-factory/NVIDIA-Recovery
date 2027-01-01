#!/usr/bin/env bash

# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright (c) 2026 Yunova Co., Ltd. All rights reserved.

set -euo pipefail

checker="$(cd "$(dirname "${BASH_SOURCE[0]}")/../files/checker-scripts" && pwd)/check-prometheus.sh"
export DEPCHK_SKIP_INSTALL=1 PROM_URL=https://prometheus.example.com
TEXTFILE_DIR="$(mktemp -d)"
export TEXTFILE_DIR
trap 'rm -rf "$TEXTFILE_DIR"' EXIT

# Give the real entrypoint a response body, final HTTP status and transport result.
curl() {
  local output=''
  while (($#)); do
    case "$1" in
      -o|--output) output="$2"; shift ;;
    esac
    shift
  done
  if [[ -n "$output" ]]; then
    printf '%s' "$BODY" >"$output"
    printf '%s' "$HTTP_CODE"
  else
    printf '%s' "$BODY"
  fi
  return "$CURL_RC"
}
export -f curl

check() {
  local expected="$1" actual=0
  rm -f "$TEXTFILE_DIR/dependency_checker_prometheus.prom"
  if BODY="$2" HTTP_CODE="${3:-200}" CURL_RC="${4:-0}" bash "$checker"; then
    actual=1
  fi
  if [[ "$actual" != "$expected" ]] ||
    ! grep -Fxq "dependency_checker_test_status{test=\"prometheus\"} $expected" \
      "$TEXTFILE_DIR/dependency_checker_prometheus.prom"; then
    printf 'unexpected Prometheus probe outcome for %s\n' "$*" >&2
    exit 1
  fi
}

empty='{"status":"success","data":{"resultType":"vector","result":[]}}'
check 1 "$empty"
check 1 '{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1.25,"2"]}]}}'
check 1 '{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"0.0"]}]}}'
for count in invalid -1 0.5 NaN +Inf $'2\n'; do
  check 0 "$(jq -cn --arg count "$count" '{status:"success",data:{resultType:"vector",result:[{metric:{},value:[1,$count]}]}}')"
done
check 0 '<html>not a query result</html>'
check 0 '{"status":"error","error":"query timed out"}'
check 0 '{"status":"success","data":{"resultType":"vector","result":[{}]}}'
check 0 '{"status":"success","data":{"resultType":"matrix","result":[]}}'
check 0 ''
check 0 "$empty$empty"
check 0 "$empty" 206
check 0 "$empty" 200 18
check 1 "$empty"
PROM_URL='' check 0 "$empty"
