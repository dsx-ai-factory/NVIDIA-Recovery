// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"math"
	"strconv"
	"time"

	"github.com/cockroachdb/errors"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// JobSet v0.12 increments status.restarts for global child-Job recreation.
// Its native child Job label identifies which execution owns a Pod even when
// generations overlap. Per-Job restarts do not increment the global counter.
const jobSetRestartLabel = "jobset.sigs.k8s.io/restart-attempt"

const (
	unknownAttempt      int32 = -1
	kubernetesStartTime       = "kubernetes_start_time"
	kubernetesEndTime         = "kubernetes_end_time"
)

func workloadAttempt(w *unstructured.Unstructured) (int32, error) {
	if w.GroupVersionKind() != jobSetKind {
		// Training Operator exposes replica and container retry evidence, but
		// no qualified durable generation for a whole PyTorchJob restart.
		return 0, nil
	}
	// This strategy can retain the same child Jobs across executions, so the
	// global recreation counter and child labels cannot partition placement.
	strategy, _, _ := unstructured.NestedString(w.Object, "spec", "failurePolicy", "restartStrategy")
	if strategy == "InPlaceRestart" {
		return 0, errors.New("JobSet in-place restart strategy has no qualified execution attribution")
	}
	count, _, err := unstructured.NestedInt64(w.Object, "status", "restarts")
	if err != nil || count < 0 || count > math.MaxInt32 {
		return 0, errors.New("JobSet has an invalid global restart count")
	}
	return int32(count), nil
}

func jobSetChildAttempt(label string) int32 {
	count, err := strconv.ParseInt(label, 10, 32)
	if err != nil || count < 0 || strconv.FormatInt(count, 10) != label {
		return unknownAttempt
	}
	return int32(count)
}

// podSandboxReadyTime records when kubelet reported that the Pod sandbox
// and networking were ready. The condition can be absent on older clusters
// or change when the sandbox is recreated.
func podSandboxReadyTime(pod *corev1.Pod) time.Time {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReadyToStartContainers && condition.Status == corev1.ConditionTrue {
			return condition.LastTransitionTime.UTC()
		}
	}
	return time.Time{}
}

func earlierTime(a, b time.Time) time.Time {
	if !b.IsZero() && (a.IsZero() || b.Before(a)) {
		return b
	}
	return a
}

func parseExecutionTime(raw any) time.Time {
	value, _ := raw.(string)
	parsed, _ := time.Parse(time.RFC3339Nano, value)
	return parsed.UTC()
}
