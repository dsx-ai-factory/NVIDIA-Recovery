#!/bin/bash

# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

#SBATCH --array=0-1
#SBATCH --time=00:20:00
#SBATCH --open-mode=append
#SBATCH --output=ARRAY_TASK_LOG
set -euo pipefail

: "${GATE_DIRECTORY:?GATE_DIRECTORY is required}"

task="${SLURM_ARRAY_TASK_ID:?expected a concrete array task}"
attempt="${SLURM_RESTART_COUNT:-0}"
gate="$GATE_DIRECTORY/$task.$attempt"

# Each action belongs to one task attempt. The shared log survives requeue so
# Watcher and Job Manager must use the occurrence time to select the attempt.
while true; do
  if [[ -f "$gate.save" ]]; then
    rm -- "$gate.save"
    echo "Done saving distributed checkpoint for array task $task attempt $attempt"
  fi
  if [[ -f "$gate.load" ]]; then
    rm -- "$gate.load"
    echo "Done restoring checkpoint for array task $task attempt $attempt"
  fi
  if [[ -f "$gate.fail" ]]; then
    echo "array task $task attempt $attempt exiting with an application failure"
    exit 1
  fi
  if [[ -f "$gate.finish" ]]; then
    exit 0
  fi
  echo "array task $task attempt $attempt running"
  sleep 2
done
